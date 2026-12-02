package monitor

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"time"

	"golang.org/x/sys/unix"
	"golang.org/x/term"
)

const dashboardRefreshInterval = time.Second

func (m *Monitor) RunDashboard(ctx context.Context, writer io.Writer) error {
	fd := int(os.Stdin.Fd())

	if !term.IsTerminal(fd) {
		return m.runDashboard(ctx, writer, dashboardRefreshInterval)
	}

	oldState, err := term.MakeRaw(fd)
	if err != nil {
		return fmt.Errorf("failed to enable terminal input: %w", err)
	}

	defer func() {
		if err := term.Restore(fd, oldState); err != nil {
			fmt.Fprintf(os.Stderr, "failed to restore terminal: %v\n", err)
		}
	}()

	keys := make(chan byte, 1)
	done := make(chan struct{})
	readerDone := make(chan struct{})

	defer func() {
		close(done)
		<-readerDone
	}()

	go func() {
		defer close(readerDone)
		defer close(keys)

		pollFD := []unix.PollFd{
			{
				Fd:     int32(fd),
				Events: unix.POLLIN,
			},
		}

		var input [1]byte

		for {
			select {
			case <-done:
				return
			default:
			}

			n, err := unix.Poll(pollFD, 100)
			if err != nil {
				if errors.Is(err, unix.EINTR) {
					continue
				}

				return
			}

			if n == 0 {
				continue
			}

			if pollFD[0].Revents&(unix.POLLERR|unix.POLLHUP|unix.POLLNVAL) != 0 {
				return
			}

			if pollFD[0].Revents&unix.POLLIN == 0 {
				continue
			}

			n, err = unix.Read(fd, input[:])
			if err != nil {
				if errors.Is(err, unix.EINTR) || errors.Is(err, unix.EAGAIN) {
					continue
				}

				return
			}

			if n == 0 {
				return
			}

			select {
			case keys <- input[0]:
			case <-done:
				return
			}
		}
	}()

	return m.runDashboardWithKeys(
		ctx,
		writer,
		dashboardRefreshInterval,
		keys,
	)
}

func (m *Monitor) runDashboard(
	ctx context.Context,
	writer io.Writer,
	interval time.Duration,
) error {
	return m.runDashboardWithKeys(ctx, writer, interval, nil)
}

func (m *Monitor) runDashboardWithKeys(
	ctx context.Context,
	writer io.Writer,
	interval time.Duration,
	keys <-chan byte,
) error {
	if m == nil || m.db == nil {
		return fmt.Errorf("monitor database is not initialized")
	}

	if ctx == nil {
		return fmt.Errorf("dashboard context is nil")
	}

	if writer == nil {
		return fmt.Errorf("dashboard writer is nil")
	}

	if interval <= 0 {
		return fmt.Errorf("dashboard refresh interval must be positive")
	}

	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		if err := ctx.Err(); err != nil {
			return err
		}

		if err := m.refreshDashboard(ctx, writer); err != nil {
			return err
		}

		select {
		case <-ctx.Done():
			return ctx.Err()

		case <-ticker.C:

		case key, ok := <-keys:
			if !ok {
				keys = nil
				continue
			}

			switch key {
			case 'q', 'Q', 3:
				return nil

			case 'r', 'R':
				continue
			}
		}
	}
}

func (m *Monitor) refreshDashboard(ctx context.Context, writer io.Writer) error {
	stats, statsErr := m.GetStats(ctx)
	jobs, jobsErr := m.GetRecentJobs(ctx, recentJobLimit)

	if err := ctx.Err(); err != nil {
		return err
	}

	var refreshErr error

	if statsErr != nil || jobsErr != nil {
		refreshErr = errors.Join(statsErr, jobsErr)
	}

	if _, err := io.WriteString(writer, "\033[H\033[2J"); err != nil {
		return fmt.Errorf("failed to clear dashboard: %w", err)
	}

	if err := RenderDashboard(writer, stats, jobs, time.Now(), refreshErr); err != nil {
		return fmt.Errorf("failed to refresh dashboard: %w", err)
	}

	return nil
}
