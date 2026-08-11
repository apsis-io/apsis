package sqlstore

import "log/slog"

// EventKind identifies a sqlstore domain event (see Event).
type EventKind string

const (
	EventWrite       EventKind = "write"        // a committed create/update/delete
	EventCompact     EventKind = "compact"      // a compaction round reaped events rows
	EventTTLExpire   EventKind = "ttl-expire"   // the TTL sweep expired leased objects
	EventVacuum      EventKind = "vacuum"       // incremental_vacuum returned freelist pages to the OS
	EventRestore     EventKind = "restore"      // the primary DB was restored from the replica on boot
	EventReplicaSync EventKind = "replica-sync" // the durable-replica frontier advanced (see DurableRevision)
	EventError       EventKind = "error"        // a background-loop operation failed
)

// Event is a structured domain event emitted by a Store/DB to the Observer
// registered via WithObserver — how sqlstore surfaces what it's doing (writes,
// compaction, TTL expiry, replication, restore) to the outside, since its
// background work is otherwise silent. Fields not relevant to a given Kind are
// left zero.
//
// The Observer is invoked synchronously on the emitting goroutine (a write's
// batch goroutine, a maintenance tick, the durability tracker), so it must be
// cheap and non-blocking — offload anything heavy to your own goroutine.
type Event struct {
	Kind EventKind

	// Write: the committed revision, its key, and CREATE/UPDATE/DELETE.
	Rev  uint64
	Key  string
	Type string

	// Compact: Count rows reaped this round, Watermark = the new compaction
	// revision. TTLExpire: Count objects expired.
	Count     int
	Watermark uint64

	// ReplicaSync / Restore: DurableRev is the highest revision now durably on
	// the replica; CurrentRev is the store's current revision; AtRisk =
	// CurrentRev - DurableRev, i.e. writes present in the RAM primary but not
	// yet durably replicated (lost on a hard crash before the next sync).
	DurableRev uint64
	CurrentRev uint64
	AtRisk     uint64

	// EventError: Op names the failed operation and Err carries the cause.
	Op  string
	Err error
}

// Observer receives Events. Register one with WithObserver. It must be fast and
// non-blocking (see Event).
type Observer func(Event)

// SlogObserver returns an Observer that logs each Event through logger: notable
// events (compaction, TTL expiry, restore, replica-sync, error) at Info/Error,
// and the high-volume per-write events at Debug so they stay off unless debug
// logging is explicitly enabled. Convenient for wiring sqlstore events into an
// apiserver's klog/slog pipeline: WithObserver(sqlstore.SlogObserver(logger)).
func SlogObserver(logger *slog.Logger) Observer {
	return func(e Event) {
		switch e.Kind {
		case EventWrite:
			logger.Debug("sqlstore write", "rev", e.Rev, "key", e.Key, "type", e.Type)
		case EventCompact:
			logger.Info("sqlstore compaction", "reaped", e.Count, "watermark", e.Watermark)
		case EventTTLExpire:
			logger.Info("sqlstore ttl expiry", "expired", e.Count)
		case EventVacuum:
			logger.Info("sqlstore incremental vacuum", "pagesReturned", e.Count)
		case EventRestore:
			logger.Info("sqlstore restored from replica on boot", "rev", e.Rev)
		case EventReplicaSync:
			logger.Info("sqlstore durable-replica frontier", "durableRev", e.DurableRev, "currentRev", e.CurrentRev, "atRisk", e.AtRisk)
		case EventError:
			logger.Error("sqlstore background error", "op", e.Op, "err", e.Err)
		}
	}
}

// emit delivers an event to the DB's observer, if one is registered.
func (d *DB) emit(e Event) {
	if d.observer != nil {
		d.observer(e)
	}
}
