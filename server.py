import json
import re
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer


DRIVERS = ("alex", "bea", "casey")
dispatch_mutex = threading.Lock()
ride = None


class Ride:
    def __init__(self, pickup):
        self.pickup = pickup
        self.driver = None
        self.offered = set()
        self.declined = set()
        self.offer_slots = threading.BoundedSemaphore(2)
        self.offer_next_drivers()

    def offer_next_drivers(self):
        for driver in DRIVERS:
            if driver in self.offered or driver in self.declined:
                continue
            if not self.offer_slots.acquire(blocking=False):
                break
            self.offered.add(driver)

    def view(self):
        if self.driver:
            status = "MATCHED"
        else:
            status = "LOOKING" if self.offered else "NO_DRIVERS"
        return {"pickup": self.pickup, "status": status, "driver": self.driver}

    def respond(self, driver, action):
        if self.driver:
            return 409, {"error": "ride already matched", **self.view()}
        if driver not in self.offered:
            return 409, {"error": "driver has no active offer"}

        if action == "accept":
            self.driver = driver
            while self.offered:
                self.offered.pop()
                self.offer_slots.release()
        else:
            self.offered.remove(driver)
            self.declined.add(driver)
            self.offer_slots.release()
            self.offer_next_drivers()
        return 200, self.view()


class DispatchHandler(BaseHTTPRequestHandler):
    def reply(self, code, body):
        payload = json.dumps(body).encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        self.wfile.write(payload)

    def do_GET(self):
        offer = re.fullmatch(r"/drivers/([a-z]+)/offer", self.path)
        with dispatch_mutex:
            if self.path == "/ride" and ride is not None:
                code, body = 200, ride.view()
            elif offer and offer[1] in DRIVERS:
                active_offer = ride.view() if ride and offer[1] in ride.offered else None
                code, body = 200, {"offer": active_offer}
            else:
                code, body = 404, {"error": "ride or endpoint not found"}
        self.reply(code, body)

    def do_POST(self):
        if self.path == "/ride":
            self.create_ride()
            return

        action = re.fullmatch(r"/drivers/([a-z]+)/(accept|decline)", self.path)
        with dispatch_mutex:
            if not action or action[1] not in DRIVERS or ride is None:
                code, body = 404, {"error": "ride or endpoint not found"}
            else:
                code, body = ride.respond(action[1], action[2])
        self.reply(code, body)

    def create_ride(self):
        global ride
        try:
            length = int(self.headers.get("Content-Length", "0"))
            if not 0 < length <= 1024:
                raise ValueError
            data = json.loads(self.rfile.read(length))
            pickup = data.get("pickup") if isinstance(data, dict) else None
            if not isinstance(pickup, str) or not pickup.strip():
                raise ValueError
        except ValueError:
            self.reply(400, {"error": "send a JSON body with a nonempty pickup"})
            return

        with dispatch_mutex:
            if ride is None:
                ride = Ride(pickup.strip())
                code, body = 201, ride.view()
            else:
                code, body = 409, {"error": "the demo already has a ride"}
        self.reply(code, body)


if __name__ == "__main__":
    with ThreadingHTTPServer(("127.0.0.1", 8001), DispatchHandler) as server:
        print("Ride dispatch running at http://127.0.0.1:8001")
        try:
            server.serve_forever()
        except KeyboardInterrupt:
            print("\nRide dispatch closed.")
