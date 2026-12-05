package cron

import robfigcron "github.com/robfig/cron/v3"

// scheduleParser accepts standard 5-field expressions, @descriptors and CRON_TZ= prefixes.
var scheduleParser = robfigcron.NewParser(
	robfigcron.Minute | robfigcron.Hour | robfigcron.Dom |
		robfigcron.Month | robfigcron.Dow | robfigcron.Descriptor,
)
