package monitor

import (
	"fmt"
	"io"
	"strings"
	"time"
)

const (
	dashboardWidth = 64
	recentJobLimit = 10
)

func RenderDashboard(
	writer io.Writer,
	stats *Stats,
	jobs []RecentJob,
	lastUpdated time.Time,
	err error,
) error {
	if writer == nil {
		return fmt.Errorf("dashboard writer is nil")
	}

	var output strings.Builder

	line := strings.Repeat("=", dashboardWidth)

	fmt.Fprintln(&output, line)
	fmt.Fprintln(&output, "                  WEBHOOK ENGINE MONITOR")
	fmt.Fprintln(&output, line)
	fmt.Fprintln(&output)

	if err != nil {
		fmt.Fprintf(&output, "Status: ERROR - %v\n", err)
	} else {
		fmt.Fprintln(&output, "Status: RUNNING")
	}

	fmt.Fprintf(&output, "Last Updated: %s\n", lastUpdated.Format("2006-01-02 15:04:05"))
	fmt.Fprintln(&output, "Refresh Interval: 1 second")

	fmt.Fprintln(&output)
	fmt.Fprintln(&output, strings.Repeat("-", dashboardWidth))
	fmt.Fprintln(&output, "JOB STATISTICS")
	fmt.Fprintln(&output, strings.Repeat("-", dashboardWidth))

	if stats == nil {
		fmt.Fprintln(&output, "Statistics unavailable")
	} else {
		fmt.Fprintf(&output, "Total Jobs:       %d\n", stats.Total)
		fmt.Fprintf(&output, "Pending:          %d\n", stats.Pending)
		fmt.Fprintf(&output, "Processing:       %d\n", stats.Processing)
		fmt.Fprintf(&output, "Succeeded:        %d\n", stats.Succeeded)
		fmt.Fprintf(&output, "Dead Letter:      %d\n", stats.DeadLetter)
		fmt.Fprintf(&output, "Total Attempts:   %d\n", stats.TotalAttempts)
	}

	fmt.Fprintln(&output)
	fmt.Fprintln(&output, strings.Repeat("-", dashboardWidth))
	fmt.Fprintf(&output, "RECENT JOBS (LATEST %d)\n", recentJobLimit)
	fmt.Fprintln(&output, strings.Repeat("-", dashboardWidth))

	fmt.Fprintf(&output, "%-24s %-16s %s\n", "JOB ID", "STATUS", "ATTEMPTS")
	fmt.Fprintln(&output, strings.Repeat("-", dashboardWidth))

	if len(jobs) == 0 {
		fmt.Fprintln(&output, "No recent jobs available")
	} else {
		for _, job := range jobs {
			fmt.Fprintf(
				&output,
				"%-24s %-16s %d\n",
				truncate(job.ID, 24),
				job.Status,
				job.Attempts,
			)
		}
	}

	fmt.Fprintln(&output)
	fmt.Fprintln(&output, line)
	fmt.Fprintln(&output, "Press Q to quit | Press R to refresh")
	fmt.Fprintln(&output, line)

	_, writeErr := io.WriteString(writer, output.String())
	if writeErr != nil {
		return fmt.Errorf("failed to render dashboard: %w", writeErr)
	}

	return nil
}

func truncate(value string, maxLength int) string {
	if len(value) <= maxLength {
		return value
	}

	return value[:maxLength-3] + "..."
}
