#!/bin/sh
# Builds the app page into ui/: the app's own script and the Mixtape card bundle beside it.
# The Node tools live in the shared venv two levels up, so nothing lands in the synced project folder.
# Tauri runs this before every build (beforeBuildCommand).
set -e
APP=$(cd "$(dirname "$0")" && pwd)
ROOT=$(dirname "$APP")
VENV=${CLOUDLESS_VENV:-$(dirname "$(dirname "$ROOT")")/venv}
TOOLS=$VENV/node/mixtape
DEPS=$VENV/node/mixtape-app
MIXTAPE=${MIXTAPE_REPO:-$(dirname "$ROOT")/integration}
export PATH=$VENV/bin:$PATH NODE_PATH=$DEPS/node_modules

cd "$APP"
"$TOOLS/node_modules/typescript/bin/tsc" -p "$DEPS/tsconfig.json" --noEmit
"$TOOLS/node_modules/esbuild/bin/esbuild" src/main.ts --bundle --format=esm --target=es2022 --minify \
  --legal-comments=none --outfile="$ROOT/ui/app.js" "$@"

# The page and the card for the television (mixtape-tv, Chrome 68)
mkdir -p "$ROOT/ui/tv"
"$TOOLS/node_modules/esbuild/bin/esbuild" src/tv.ts --bundle --format=esm --target=chrome68 --minify \
  --legal-comments=none --outfile="$ROOT/ui/tv/app.js" "$@"
cp "$MIXTAPE/custom_components/cloudless_mixtape/frontend/cloudless-mixtape-card-legacy.js" "$ROOT/ui/tv/card.js"
cp "$MIXTAPE/custom_components/cloudless_mixtape/frontend/cloudless-mixtape-card.js" "$ROOT/ui/cloudless-mixtape-card.js"
