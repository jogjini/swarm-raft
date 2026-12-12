import { useMemo, useState } from "react";
import { formatEventSummary } from "../trace/format";
import { eventsNearTick, type ReplayIndex } from "../trace/replay";
import type { SendEvent, TraceEvent } from "../trace/types";

type EventFilter = "all" | "raft" | "client" | "faults";

interface EventInspectorProps {
  index: ReplayIndex;
  tick: number;
  selectedEventIndex: number | null;
  selectedMessageId: number | null;
  onSelectEvent: (eventIndex: number | null) => void;
  onClearMessageSelection: () => void;
  onSeek: (tick: number) => void;
}

function matchesFilter(event: TraceEvent, filter: EventFilter, hideHeartbeats: boolean): boolean {
  if (
    hideHeartbeats &&
    event.kind === "send" &&
    event.msg.type === "AppendEntries" &&
    event.msg.entries.length === 0
  ) {
    return false;
  }
  if (filter === "all") return true;
  if (filter === "raft") {
    if (event.kind === "role" || event.kind === "log" || event.kind === "commit") return true;
    if (event.kind === "send") {
      return event.msg.type !== "ClientRequest" && event.msg.type !== "ClientResponse";
    }
    return false;
  }
  if (filter === "client") {
    if (event.kind === "invoke" || event.kind === "complete" || event.kind === "timeout") {
      return true;
    }
    if (event.kind === "send") {
      return event.msg.type === "ClientRequest" || event.msg.type === "ClientResponse";
    }
    return false;
  }
  // faults
  return (
    event.kind === "crash" ||
    event.kind === "restart" ||
    event.kind === "partition" ||
    event.kind === "heal" ||
    event.kind === "drop" ||
    event.kind === "violation"
  );
}

export function EventInspector({
  index,
  tick,
  selectedEventIndex,
  selectedMessageId,
  onSelectEvent,
  onClearMessageSelection,
  onSeek,
}: EventInspectorProps) {
  const [filter, setFilter] = useState<EventFilter>("all");
  const [hideHeartbeats, setHideHeartbeats] = useState(false);

  const nearby = useMemo(() => {
    const raw = eventsNearTick(index.trace, tick, 16, 160);
    return raw.filter(({ event }) => matchesFilter(event, filter, hideHeartbeats));
  }, [index.trace, tick, filter, hideHeartbeats]);

  const inspectedPayload = useMemo(() => {
    if (selectedMessageId !== null) {
      const sendEv = index.sendById.get(selectedMessageId);
      if (sendEv) {
        return {
          title: `In-Flight Msg #${sendEv.id} (${sendEv.from} → ${sendEv.to}, t=${sendEv.t}→${sendEv.deliver_at})`,
          data: sendEv,
        };
      }
    }
    if (selectedEventIndex !== null) {
      const ev = index.trace.events[selectedEventIndex];
      if (ev) {
        let linkedSend: SendEvent | undefined;
        if (ev.kind === "deliver" || ev.kind === "drop") {
          linkedSend = index.sendById.get(ev.id);
        }
        return {
          title: `Event #${selectedEventIndex} · ${ev.kind} @ t=${ev.t}`,
          data: linkedSend ? { event: ev, message: linkedSend } : ev,
        };
      }
    }
    return null;
  }, [index, selectedEventIndex, selectedMessageId]);

  return (
    <section className="panel" aria-label="Event inspector">
      <div className="panel-header">
        <h2 className="panel-title">
          Event Inspector
          <span className="panel-subtitle mono">t={tick} ±16</span>
        </h2>
        <div className="filter-pills">
          {(["all", "raft", "client", "faults"] as const).map((f) => (
            <button
              key={f}
              type="button"
              className={`filter-pill${filter === f ? " active" : ""}`}
              onClick={() => setFilter(f)}
            >
              {f}
            </button>
          ))}
          <button
            type="button"
            className={`filter-pill${hideHeartbeats ? " active" : ""}`}
            onClick={() => setHideHeartbeats((v) => !v)}
            title="Hide empty AppendEntries heartbeats"
          >
            no-HB
          </button>
        </div>
      </div>

      <div className="inspector-body">
        <div className="event-list">
          {nearby.length === 0 ? (
            <div className="empty-state">No matching events near tick {tick}.</div>
          ) : (
            nearby.map(({ index: evIdx, event }) => {
              const isAtTick = event.t === tick;
              const isSelected = selectedEventIndex === evIdx && selectedMessageId === null;
              const isViolation = event.kind === "violation";
              const rowClass = [
                "event-row",
                isAtTick ? "at-tick" : "",
                isSelected ? "selected" : "",
                isViolation ? "is-violation" : "",
              ]
                .filter(Boolean)
                .join(" ");

              return (
                <button
                  key={evIdx}
                  type="button"
                  className={rowClass}
                  onClick={() => {
                    onClearMessageSelection();
                    onSelectEvent(evIdx);
                    if (event.t !== tick) onSeek(event.t);
                  }}
                >
                  <span className="event-tick mono">t{event.t}</span>
                  <span className={`event-kind ${event.kind} mono`}>{event.kind}</span>
                  <span className="event-summary mono">{formatEventSummary(event)}</span>
                </button>
              );
            })
          )}
        </div>

        <div className="payload-drawer">
          <div className="payload-header mono">
            <span>
              {inspectedPayload
                ? inspectedPayload.title
                : "Click any event or in-flight message to inspect payload"}
            </span>
            {inspectedPayload && (
              <button
                type="button"
                className="filter-pill"
                onClick={() => {
                  onClearMessageSelection();
                  onSelectEvent(null);
                }}
              >
                clear
              </button>
            )}
          </div>
          {inspectedPayload && (
            <pre className="payload-pre mono">
              {JSON.stringify(inspectedPayload.data, null, 2)}
            </pre>
          )}
        </div>
      </div>
    </section>
  );
}
