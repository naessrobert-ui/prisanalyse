"""Run oil collector with read-only S3 access and simulated uploads."""
import io, contextlib, json, csv
from pathlib import Path
from scripts import oil_flow_collector as oil

class Preview:
    def __init__(self, client):
        self.get_object = client.get_object
        self.exceptions = client.exceptions
        self.outputs = {}
    def put_object(self, *, Bucket, Key, Body, **kwargs):
        self.outputs[Key] = Body
    def upload_file(self, filename, bucket, key, **kwargs):
        self.outputs[key] = Path(filename).read_bytes()

preview = Preview(oil.s3_client())
before = oil.read_history(preview)
if not before:
    raise SystemExit("Mangler historikk")
oil.s3_client = lambda: preview
log = io.StringIO()
with contextlib.redirect_stdout(log):
    result = oil.main()
for line in log.getvalue().splitlines():
    if line.startswith(("Hormuz:", "China-bound")):
        print(line)
def output(path):
    return preview.outputs[oil.PREFIX + "/" + path]
ships = json.loads(output("vessels/latest.json"))["vessels"]
history = list(csv.DictReader(io.StringIO(output("aggregates/flow_history.csv").decode("utf-8"))))
size = len(output("maps/latest.html"))
print("Relevante tankskip:",len(ships),"Kart i byte:",size)
print("Historikk før og simulert etter:",len(before),len(history))
if result or not ships or size < 1000 or len(history) <= len(before) or "Hormuz:" not in log.getvalue():
    raise SystemExit("Kontroll feilet. Ingen opplasting.")
print("OK: oljejobb simulert. Ingen data skrevet til S3.")
