package replication

import (
	"context"
	"time"

	"github.com/gnana997/pgcurrent/internal/change"
)

// deliver sends tx to out, waiting as long as the consumer needs. While it
// waits, keepAlive is called every interval so the server does not drop the
// connection.
func deliver(ctx context.Context, out chan<- *change.Transaction, tx *change.Transaction,
	interval time.Duration, keepAlive func() error) error {
	for {
		select {
		case out <- tx:
			return nil
		case <-time.After(interval):
			if err := keepAlive(); err != nil {
				return err
			}
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}
