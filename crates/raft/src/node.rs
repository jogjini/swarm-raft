//! The Raft state machine (Raft paper, Figure 2).

use std::collections::{BTreeMap, BTreeSet};

use crate::log::Log;
use crate::rng::Rng;
use crate::{
    Bugs, Config, Entry, Envelope, LogIndex, Message, NodeId, NotLeader, PersistentState, RaftEvent, Ready,
    Role, Term,
};

/// The leader's view of one follower (§5.3).
struct Progress {
    /// Next entry to send. Advanced optimistically as entries are sent, so successive
    /// proposals are pipelined rather than resent; a rejection rewinds it.
    next_index: LogIndex,
    /// Highest entry known to be replicated on the follower.
    match_index: LogIndex,
}

/// Role-specific volatile state, rebuilt on every transition so nothing leaks across terms.
enum State {
    Follower,
    Candidate { votes: BTreeSet<NodeId> },
    Leader { progress: BTreeMap<NodeId, Progress> },
}

pub struct Raft {
    config: Config,
    /// Every member except this node.
    peers: BTreeSet<NodeId>,
    rng: Rng,
    // Persistent state.
    term: Term,
    voted_for: Option<NodeId>,
    log: Log,
    // Volatile state.
    state: State,
    leader: Option<NodeId>,
    commit_index: LogIndex,
    /// Ticks since the role's timer was reset: the election timer for followers and
    /// candidates, the heartbeat timer for leaders.
    elapsed: u64,
    election_timeout: u64,
    ready: Ready,
}

impl Raft {
    /// Fresh node with an empty log.
    pub fn new(config: Config, seed: u64) -> Self {
        Self::restore(config, PersistentState::default(), seed)
    }

    /// Node restarting from durable state. Volatile state (role, commit index,
    /// leader bookkeeping) starts from scratch: follower, commit index 0.
    pub fn restore(config: Config, state: PersistentState, seed: u64) -> Self {
        let peers = config.peers.iter().copied().filter(|&p| p != config.id).collect();
        let voted_for = if config.bugs.forget_vote_on_restart {
            None
        } else {
            state.voted_for
        };
        let mut raft = Raft {
            rng: Rng::new(seed, config.id),
            config,
            peers,
            term: state.current_term,
            voted_for,
            log: Log::new(state.log),
            state: State::Follower,
            leader: None,
            commit_index: 0,
            elapsed: 0,
            election_timeout: 0,
            ready: Ready::default(),
        };
        raft.reset_election_timer();
        raft
    }

    pub fn tick(&mut self) {
        self.elapsed += 1;
        if matches!(self.state, State::Leader { .. }) {
            if self.elapsed >= self.config.heartbeat_interval {
                self.broadcast_append();
            }
        } else if self.elapsed >= self.election_timeout {
            self.campaign();
        }
    }

    /// Messages addressed to another node or from a non-member are ignored.
    pub fn step(&mut self, envelope: Envelope) {
        let Envelope { from, to, msg } = envelope;
        // A term of u64::MAX could never be exceeded, so adopting it would wedge elections.
        if to != self.config.id || !self.peers.contains(&from) || msg.term() == Term::MAX {
            return;
        }
        // §5.1: a message from a later term turns this node into a follower of that term,
        // whatever the message is. Only AppendEntries proves who the leader is.
        if msg.term() > self.term {
            let leader = matches!(msg, Message::AppendEntries { .. }).then_some(from);
            self.become_follower(msg.term(), leader);
        }
        match msg {
            Message::RequestVote {
                term,
                last_log_index,
                last_log_term,
            } => self.on_request_vote(from, term, last_log_index, last_log_term),
            Message::RequestVoteResponse { term, granted } => self.on_vote_response(from, term, granted),
            Message::AppendEntries {
                term,
                prev_log_index,
                prev_log_term,
                entries,
                leader_commit,
            } => self.on_append_entries(from, term, prev_log_index, prev_log_term, entries, leader_commit),
            Message::AppendEntriesResponse {
                term,
                success,
                match_index,
            } => self.on_append_response(from, term, success, match_index),
        }
    }

    /// Append a command to the leader's log. Returns the index it will occupy if committed.
    ///
    /// The leader sends AppendEntries to every peer immediately; followers that are caught
    /// up receive just the new entry, lagging ones their next batch.
    pub fn propose(&mut self, data: Vec<u8>) -> Result<LogIndex, NotLeader> {
        if !matches!(self.state, State::Leader { .. }) {
            return Err(NotLeader {
                leader_hint: self.leader,
            });
        }
        let index = self.log.append(self.term, data);
        self.broadcast_append();
        self.maybe_commit();
        Ok(index)
    }

    pub fn take_ready(&mut self) -> Ready {
        std::mem::take(&mut self.ready)
    }

    pub fn persistent_state(&self) -> PersistentState {
        PersistentState {
            current_term: self.term,
            voted_for: self.voted_for,
            log: self.log.entries().to_vec(),
        }
    }

    pub fn id(&self) -> NodeId {
        self.config.id
    }

    pub fn role(&self) -> Role {
        match self.state {
            State::Follower => Role::Follower,
            State::Candidate { .. } => Role::Candidate,
            State::Leader { .. } => Role::Leader,
        }
    }

    pub fn term(&self) -> Term {
        self.term
    }

    pub fn leader(&self) -> Option<NodeId> {
        self.leader
    }

    pub fn commit_index(&self) -> LogIndex {
        self.commit_index
    }

    pub fn log(&self) -> &[Entry] {
        self.log.entries()
    }

    // --- Elections (§5.2) ---

    fn campaign(&mut self) {
        self.term += 1;
        self.voted_for = Some(self.config.id);
        self.leader = None;
        self.state = State::Candidate {
            votes: BTreeSet::new(),
        };
        self.reset_election_timer();
        self.ready
            .events
            .push(RaftEvent::BecameCandidate { term: self.term });
        self.broadcast(Message::RequestVote {
            term: self.term,
            last_log_index: self.log.last_index(),
            last_log_term: self.log.last_term(),
        });
        self.record_vote(self.config.id);
    }

    fn on_request_vote(
        &mut self,
        candidate: NodeId,
        term: Term,
        last_log_index: LogIndex,
        last_log_term: Term,
    ) {
        // §5.2: one vote per term; §5.4.1: only for a candidate whose log is at least as
        // up to date, so a winner always holds every committed entry.
        let granted = term == self.term
            && self.voted_for.is_none_or(|v| v == candidate)
            && (self.config.bugs.skip_log_up_to_date_check
                || self.log.is_up_to_date(last_log_term, last_log_index));
        if granted {
            self.voted_for = Some(candidate);
            self.reset_election_timer();
        }
        self.send(
            candidate,
            Message::RequestVoteResponse {
                term: self.term,
                granted,
            },
        );
    }

    fn on_vote_response(&mut self, voter: NodeId, term: Term, granted: bool) {
        if granted && term == self.term {
            self.record_vote(voter);
        }
    }

    fn record_vote(&mut self, voter: NodeId) {
        let quorum = self.quorum();
        let State::Candidate { votes } = &mut self.state else {
            return;
        };
        votes.insert(voter);
        if votes.len() >= quorum {
            self.become_leader();
        }
    }

    fn become_follower(&mut self, term: Term, leader: Option<NodeId>) {
        if term > self.term {
            self.term = term;
            self.voted_for = None;
        }
        // Figure 2 resets the election timer only on a granted vote or the leader's
        // AppendEntries (both handled by the callers). Resetting on every higher term would
        // let a stale candidate, whose votes are always rejected, starve elections forever.
        // A deposed leader's `elapsed` counted heartbeats, so its timer starts fresh.
        if matches!(self.state, State::Leader { .. }) {
            self.reset_election_timer();
        }
        self.state = State::Follower;
        self.leader = leader;
        self.ready.events.push(RaftEvent::BecameFollower { term, leader });
    }

    fn become_leader(&mut self) {
        let next_index = self.log.last_index() + 1;
        let progress = self.peers.iter().map(|&p| {
            (
                p,
                Progress {
                    next_index,
                    match_index: 0,
                },
            )
        });
        self.state = State::Leader {
            progress: progress.collect(),
        };
        self.leader = Some(self.config.id);
        self.ready
            .events
            .push(RaftEvent::BecameLeader { term: self.term });
        // §5.4.2 forbids committing earlier-term entries by counting replicas, so a fresh
        // leader commits them, and learns the commit index, through a current-term no-op (§8).
        self.log.append(self.term, Vec::new());
        self.broadcast_append();
        self.maybe_commit();
    }

    fn reset_election_timer(&mut self) {
        self.elapsed = 0;
        self.election_timeout = self
            .rng
            .range(self.config.election_timeout_min, self.config.election_timeout_max);
    }

    // --- Replication (§5.3) ---

    fn broadcast_append(&mut self) {
        self.elapsed = 0;
        for peer in self.peers.clone() {
            self.send_append(peer);
        }
    }

    fn send_append(&mut self, to: NodeId) {
        let State::Leader { progress } = &mut self.state else {
            return;
        };
        let p = progress.get_mut(&to).expect("leader tracks every peer");
        let prev_log_index = p.next_index - 1;
        let entries = self.log.slice(p.next_index, self.config.max_batch).to_vec();
        p.next_index += entries.len() as LogIndex;
        let msg = Message::AppendEntries {
            term: self.term,
            prev_log_index,
            prev_log_term: self
                .log
                .term(prev_log_index)
                .expect("next_index <= last_index + 1"),
            entries,
            leader_commit: self.commit_index,
        };
        self.send(to, msg);
    }

    fn on_append_entries(
        &mut self,
        leader: NodeId,
        term: Term,
        prev_log_index: LogIndex,
        prev_log_term: Term,
        entries: Vec<Entry>,
        leader_commit: LogIndex,
    ) {
        if term < self.term {
            // Reply with our term so the stale leader steps down.
            let msg = Message::AppendEntriesResponse {
                term: self.term,
                success: false,
                match_index: 0,
            };
            return self.send(leader, msg);
        }
        // Entries must directly follow prev_log_index; anything else is malformed and would
        // corrupt the log or commit index.
        let contiguous = (1..)
            .zip(&entries)
            .all(|(offset, e)| prev_log_index.checked_add(offset) == Some(e.index));
        if !contiguous {
            return;
        }
        if !matches!(self.state, State::Follower) || self.leader != Some(leader) {
            self.become_follower(term, Some(leader));
        }
        self.reset_election_timer();

        let (success, match_index) = if self.log.term(prev_log_index) == Some(prev_log_term) {
            let last_new = prev_log_index + entries.len() as LogIndex;
            if let Some(conflict) = self.log.merge(entries) {
                // Leader Completeness (§5.4): a current leader never contradicts a committed entry.
                debug_assert!(
                    conflict > self.commit_index || self.config.bugs != Bugs::default(),
                    "node {} overwrote committed entry {conflict}",
                    self.config.id
                );
            }
            // Entries past `last_new` may be leftovers from an older term that the leader has
            // not checked yet, so its commit index only applies up to `last_new`.
            self.advance_commit(leader_commit.min(last_new));
            (true, last_new)
        } else {
            (false, self.conflict_hint(prev_log_index))
        };
        self.send(
            leader,
            Message::AppendEntriesResponse {
                term: self.term,
                success,
                match_index,
            },
        );
    }

    /// Where the leader should resume after a rejected `prev_log_index`: just past our log
    /// if it is too short, otherwise the start of the conflicting term, skipping the whole
    /// term in one round trip instead of one entry at a time.
    fn conflict_hint(&self, prev_log_index: LogIndex) -> LogIndex {
        if prev_log_index > self.log.last_index() {
            self.log.last_index() + 1
        } else {
            self.log.first_index_of_term_at(prev_log_index)
        }
    }

    fn on_append_response(&mut self, from: NodeId, term: Term, success: bool, match_index: LogIndex) {
        if term != self.term {
            return;
        }
        let last_index = self.log.last_index();
        let State::Leader { progress } = &mut self.state else {
            return;
        };
        let p = progress.get_mut(&from).expect("leader tracks every peer");
        if success {
            // Duplicated or reordered acknowledgements must never move match_index back,
            // and a follower cannot hold entries this leader never had.
            if match_index <= p.match_index || match_index > last_index {
                return;
            }
            p.match_index = match_index;
            p.next_index = p.next_index.max(match_index + 1);
            let lagging = p.next_index <= last_index;
            self.maybe_commit();
            if lagging {
                self.send_append(from);
            }
        } else {
            // A rejection may be stale, but entries up to match_index are acknowledged in
            // this term, so resuming any earlier would only resend them.
            p.next_index = match_index.clamp(p.match_index + 1, last_index + 1);
            self.send_append(from);
        }
    }

    // --- Commitment ---

    fn maybe_commit(&mut self) {
        let State::Leader { progress } = &self.state else {
            return;
        };
        let mut matched: Vec<LogIndex> = progress.values().map(|p| p.match_index).collect();
        matched.push(self.log.last_index());
        matched.sort_unstable_by(|a, b| b.cmp(a));
        let replicated = matched[self.quorum() - 1];
        // §5.4.2: only current-term entries are committed by counting replicas; earlier ones
        // commit along with them. Skipping this check is the Figure 8 bug.
        if self.config.bugs.commit_previous_term || self.log.term(replicated) == Some(self.term) {
            self.advance_commit(replicated);
        }
    }

    fn advance_commit(&mut self, index: LogIndex) {
        if index <= self.commit_index {
            return;
        }
        let count = (index - self.commit_index) as usize;
        let newly = self.log.slice(self.commit_index + 1, count);
        self.ready.committed.extend_from_slice(newly);
        self.commit_index = index;
    }

    // --- Helpers ---

    fn quorum(&self) -> usize {
        let cluster_size = self.peers.len() + 1;
        cluster_size / 2 + 1
    }

    fn send(&mut self, to: NodeId, msg: Message) {
        self.ready.messages.push(Envelope {
            from: self.config.id,
            to,
            msg,
        });
    }

    fn broadcast(&mut self, msg: Message) {
        for &to in &self.peers {
            self.ready.messages.push(Envelope {
                from: self.config.id,
                to,
                msg: msg.clone(),
            });
        }
    }
}
