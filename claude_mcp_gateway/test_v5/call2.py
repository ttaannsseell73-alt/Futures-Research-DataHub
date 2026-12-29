import json, time, uuid, subprocess, sys
sys.path.insert(0,'/tmp/v5t'); from call import call, C
rid=str(uuid.uuid4())
w=call(C,"write_text",{"project":"p","relative_path":"a.txt","content":"hi","expected_sha256":"absent","request_id":rid}); print("A write queued:", json.loads(w[1])["status"])
cid=json.loads(w[1])["command_id"]
time.sleep(1.5)
subprocess.run("pkill -f v5_agent.py", shell=True)     # agent dies mid-execution
print("B result while agent dead:", json.loads(call(C,"command_result",{"command_id":cid})[1])["status"])
subprocess.Popen("LOCALAPPDATA=/tmp/v5t/state V5_BRIDGE_DIR=/tmp/v5t/bridge python3 agent/v5_agent.py >> /tmp/v5t/agent.out 2>&1", shell=True)
time.sleep(5)
r=json.loads(call(C,"command_result",{"command_id":cid})[1]); print("C after reconnect:", r["status"], r.get("result",{}).get("result",{}).get("payload"))
# normal write end to end
rid2=str(uuid.uuid4()); w2=json.loads(call(C,"write_text",{"project":"p","relative_path":"b.txt","content":"x","expected_sha256":"absent","request_id":rid2})[1]); time.sleep(6)
r2=json.loads(call(C,"command_result",{"command_id":w2["command_id"]})[1]); print("D normal write:", r2["status"], r2["result"]["result"]["payload"])
