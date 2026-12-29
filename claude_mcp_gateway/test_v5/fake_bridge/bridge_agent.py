import time, json
CALLS = []
def op_status(p): return {"bridge":"fake-v4","ok":True}
def op_write_text(p):
    time.sleep(4)
    open('/tmp/v5t/writes.log','a').write(json.dumps(p)+"\n"); return {"written":True,"request_id":p.get("request_id")}
def op_slow(p): time.sleep(30); return {"slow":"done"}
OPS={"status":op_status,"write_text":op_write_text,"system_status":op_status}
def execute(command):
    c=command["command_type"]
    if c not in OPS: raise PermissionError("unsupported command_type: "+c)
    return OPS[c](command.get("payload") or {})
