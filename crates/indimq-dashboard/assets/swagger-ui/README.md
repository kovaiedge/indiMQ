# Swagger UI (vendored)

`swagger-ui-dist` 5.36.0 (Apache-2.0, see `LICENSE` and `NOTICE`), gzipped,
served by the dashboard at `/api/docs` so the API docs work without internet
access. Only `swagger-ui-bundle.js` and `swagger-ui.css` are used.

Update:

```bash
npm pack swagger-ui-dist@5 && tar xzf swagger-ui-dist-*.tgz
gzip -9 -c package/swagger-ui-bundle.js > swagger-ui-bundle.js.gz
gzip -9 -c package/swagger-ui.css > swagger-ui.css.gz
cp package/LICENSE package/NOTICE .
```

Build without it: `default-features = false` on `indimq-dashboard` (drops the
`swagger-ui` feature; `/api/openapi.json` is still served).
