# Nisanho Logistics - production notes

## Public domain (nisanho.com)

`https://nisanho.com` cannot be made live by code changes alone. You need: (1) domain ownership/control of `nisanho.com`, (2) a public host running this app with SQL Server connectivity, and (3) DNS + HTTPS pointed at that host. I prepared the app/config for that deployment below.

## 1) Deploy the app
- Host on a public server/VPS/PaaS with Python 3.14, project dependencies, and network access to your SQL Server (`NisanhoAdmin`). The local `localhost\SQLEXPRESS` DB is not reachable from external hosts unless you expose/migrate it appropriately.
- Set env vars (see `.env.example`):
  - `FLASK_SECRET_KEY` = strong random value
  - `FLASK_HOST=0.0.0.0`
  - `PORT` = host-provided port
  - `PUBLIC_BASE_URL=https://nisanho.com`
  - `TRUST_PROXY=true`
  - `PREFERRED_URL_SCHEME=https`
  - `SESSION_COOKIE_SECURE=true`
  - `SOCKETIO_CORS_ORIGINS=https://nisanho.com,https://www.nisanho.com`
  - SQL Server connection vars for the deployed database
- Production start (behind HTTPS reverse proxy):  
  `gunicorn --worker-class gthread --workers 1 --threads 4 --bind 0.0.0.0:$PORT app:app`

## 2) DNS and HTTPS
- In your domain registrar/DNS for `nisanho.com`, add records required by your host (A/AAAA for apex, CNAME for `www`, or provider-specific records).
- Enable TLS/HTTPS (Let's Encrypt or managed cert) and redirect HTTP→HTTPS.
- After DNS propagates and the app is deployed, verify both pages load over HTTPS.

## 3) Public URLs (once live)
- Customer page: `https://nisanho.com/`
- Customer login: `https://nisanho.com/login`
- Customer portal: `https://nisanho.com/customer`
- Admin login: `https://nisanho.com/admin/login`
- Admin dashboard: `https://nisanho.com/admin`

## 4) Make it searchable
- Add/verify the site in Google Search Console and Bing Webmaster Tools.
- Submit sitemap and request indexing. Search appearance is not instant and depends on crawl/indexing.
