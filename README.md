# Registration & Raffle

Event registration, pre-registration check-in, prize set configuration, live spinning-wheel raffle draw, team breakdown, role-based access control, CSV export, and real-time multi-device cloud sync.

## Features
- **Real-Time Hybrid Cloud Sync** (`cloud-sync.js`): Syncs event settings, status, registered guests, pre-registered list, raffle sets, winners, and accounts in real time via Supabase Realtime (`public.party_sync`, isolated room `eventsprc_reg_raffle`) with `/api/sync` fallback and offline `localStorage` cache.
- **Browser CSV Export**: Export any active tab (`registration`, `pre-registration`, `raffle-sets`, `raffle-winners`, `status`, `event-details`, `accounts`) directly in any modern browser.
- **Spinning Wheel & Role Permissions**: Supports `Admin`, `Registration Committee`, `Display`, and `President` accounts with PBKDF2 password hashing.

## Deployment

### Render (Node Web Service)
Uses `render.yaml`, `package.json`, and `server.js`:
1. Push repository to GitHub (`main` branch).
2. On [Render](https://dashboard.render.com/), create a **New Web Service** connected to `eventsprc07-art/registration-and-raffle` (or deploy via Blueprint using `render.yaml`).
3. Build Command: `npm install` | Start Command: `node server.js` | Health Check Path: `/health`.

### Cloudflare Workers (Static Assets)
Uses `wrangler.jsonc`:
1. Connect GitHub repository in **Cloudflare Dashboard → Workers & Pages → Create → Import a repository**, or run `npx wrangler deploy`.
2. Root URL serves `index.html` and `cloud-sync.js` directly from edge assets.

> Note: Keep `index.html` and `Registration & Raffle (2).html` identical after any edits.
