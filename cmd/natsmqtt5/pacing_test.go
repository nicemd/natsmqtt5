package main

import (
	"io"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestSharedReplayPacingFlag(t *testing.T) {
	env := func(key string) string {
		if key == "NATSMQTT5_SHARED_REPLAY_PACING" {
			return "500ms:100ms:$share/group/jobs/#"
		}
		return ""
	}
	config, err := parseConfig(nil, env, io.Discard)
	require.NoError(t, err)
	rule := config.broker.SharedReplayPacing["$share/group/jobs/#"]
	require.Equal(t, 500*time.Millisecond, rule.After)
	require.Equal(t, 100*time.Millisecond, rule.Interval)
	const flag = "-shared-replay-pacing"
	const first = "1s:50ms:$share/one/jobs/#"
	config, err = parseConfig([]string{flag, first, flag, "2s:25ms:$share/two/x:y"}, env, io.Discard)
	require.NoError(t, err)
	require.Len(t, config.broker.SharedReplayPacing, 2)
	require.Contains(t, config.broker.SharedReplayPacing, "$share/two/x:y")
	for _, bad := range []string{"0s:1s:$share/g/#", "1s:-2s:$share/g/#", "bad", "1s:1s:", first} {
		_, err = parseConfig([]string{flag, first, flag, bad}, env, io.Discard)
		require.Error(t, err, bad)
	}
}
