# Ride Dispatch Demo

A rider requests a pickup. Two nearby drivers see the same offer. The first
driver to accept gets the ride. If one declines, the next driver gets an offer.

This standard-library HTTP server models one pickup request and three preset
drivers. Driver clients check their offers over HTTP. Restart the server for a
fresh ride. Driver IDs are demo labels, and all state is held in memory.

## Demo

Start the server from this folder with `python server.py`. In another
PowerShell terminal, create a pickup and check what each driver sees.

```powershell
$base = 'http://127.0.0.1:8001'
Invoke-RestMethod -Method Post "$base/ride" -ContentType 'application/json' `
    -Body '{"pickup":"Campus library"}'
curl.exe -sS -w '\n' "$base/drivers/alex/offer"
curl.exe -sS -w '\n' "$base/drivers/bea/offer"
curl.exe -sS -w '\n' "$base/drivers/casey/offer"
```

Alex and Bea have offers. Casey has none. If Alex declines, Casey gets the
available slot.

```powershell
curl.exe -sS -w '\n' -X POST "$base/drivers/alex/decline"
curl.exe -sS -w '\n' "$base/drivers/casey/offer"
```

Send the two remaining accepts together with the Python demo script.

```powershell
python race_accept.py
```

The script uses a barrier to release both client threads together. One accept
returns `200 OK` and the other returns `409 Conflict`. The script prints the
assigned driver. To repeat the demo, restart the server and create a fresh ride.

## What the concurrency tools do

- **Threads.** The HTTP server handles requests from drivers independently.
- **Mutex.** An accept checks whether the ride is assigned and records a winner
  in one critical section. A second accept sees the winner and fails.
- **Semaphore.** Two permits limit how many drivers may hold live offers for the
  ride. Declining returns one permit. Matching the ride closes the remaining
  offers and returns their permits. A permit represents an outstanding offer
  across requests, rather than an HTTP connection or thread.
