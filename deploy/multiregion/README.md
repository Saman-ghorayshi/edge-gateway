# Multi-region deployment guide

Two gateway instances on separate continents, DNS failover between
them, and the numbers to prove it. This is the "I run my own gateway in
two regions" story, in deployable form.

## Topology

```
                client
                  │ DNS (latency or failover routing)
      ┌───────────┴───────────┐
      ▼                       ▼
 eu gateway (VPS A)     us gateway (VPS B)
      │  Redis (local)        │  Redis (local)
      │  upstreams            │  upstreams
```

Each region is fully independent: its own Redis (rate limits are
regional, which is the correct trade for a WAN where a shared Redis
would add the very latency the design fights), its own upstreams, and
its own route config. DNS decides who serves.

## Region bootstrap (either VPS)

```bash
scp -r deploy user@vps-eu:/opt/edge-gateway
ssh user@vps-eu
cd /opt/edge-gateway/deploy
bash certs/gen-certs.sh          # demo PKI per region
docker compose -f docker-compose.prod.yml up -d
curl -s localhost:8080/healthz    # → ok
```

`docker-compose.prod.yml` (below) runs the gateway in static mode with
region-local upstreams: no Postgres dependency at the edge.

## DNS failover

Cheapest honest setup: a health-checked failover record
(Cloudflare Load Balancing, AWS Route 53 health checks, or dnsmadeeasy).
Primary A record → region A; standby → region B; the provider probes
`https://<region-host>/healthz` and removes the dead region.

Both regions run the same container image; config is a handful of env
vars, so there is nothing to sync.

## Proving it

```bash
# from a third vantage point, measure both regions and the failover:
for host in eu.example.com us.example.com; do
  curl -s -o /dev/null -w "$host: %{time_total}s\n" \
       -H "X-API-Key: ..." https://$host/orders/echo
done

# kill region A; DNS flips; requests keep succeeding off region B
```

Record a table of `time_total` per region per day and you have the
beginnings of the latency-blog post.
