#!/bin/sh
# Keeps Mixtape's service running: started at boot by the Homebrew Channel, through the file this
# script writes with "install". Without arguments it starts the service in the background.
HERE=$(cd "$(dirname "$0")" && pwd)
SERVICE=$HERE/service/mixtape-tv
RUNNING=/tmp/mixtape-tv.run
BOOT=/var/lib/webosbrew/init.d/60-mixtape

case "$1" in
  install)
    # The file outlives the app, so it looks first whether the app is still there.
    printf '#!/bin/sh\n[ -f "%s" ] && sh "%s"\nexit 0\n' "$HERE/start.sh" "$HERE/start.sh" > "$BOOT" && chmod 755 "$BOOT"
    ;;
  run)
    echo $$ > "$RUNNING"
    # After a crash again, but not over and over at once; until the app is removed.
    while [ -x "$SERVICE" ]; do
      "$SERVICE"
      sleep 10
    done
    ;;
  *)
    # Only once
    [ -f "$RUNNING" ] && grep -q start.sh "/proc/$(cat "$RUNNING")/cmdline" 2>/dev/null && exit 0
    setsid sh "$HERE/start.sh" run > /dev/null 2>&1 < /dev/null &
    ;;
esac
