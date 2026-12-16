# Local MLflow receipt integration fixture

This isolated fixture accepts a committed Tenjin event and per-subscriber delivery ID into a PostgreSQL receipt. It exercises duplicate admission, altered-payload rejection, scope separation, lease fencing, terminal success, a late dispatch mark, and signed and unsigned header generation. It uses local synthetic values and performs no outbound HTTP delivery. It creates and removes its own temporary database schema.

Run `npm ci` in this directory and supply `TENJIN_REPO`, `TENJIN_R2_LIVE=0`, and `LOCAL_POSTGRES_URL` pointing to a disposable PostgreSQL database named `fixture` on `127.0.0.1`. Then run `node mlflow-cross-repo.mjs`. The Tenjin checkout must include migration `0007_hook_receipts.sql`.

The scope argument represents a caller already authenticated by a private service boundary. No public route calls this fixture. It does not prove actual Aethersprite producer admission, PostgreSQL sender integration, Cloudflare Queue or DLQ behavior, policy fencing at send time, replay, authenticated test requests, or complete pinned MLflow wire compatibility. Do not enable it as a hosted sender. Those remain T05 qualification work.
