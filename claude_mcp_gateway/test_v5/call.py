import httpx, json, sys
def call(tok, name, args):
    r = httpx.post("http://127.0.0.1:8899/mcp", headers={"Authorization":"Bearer "+tok,"Accept":"application/json, text/event-stream","Content-Type":"application/json"},
       json={"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":name,"arguments":args}}, timeout=60)
    try:
        d=r.json(); txt=d["result"]["content"][0]["text"] if "result" in d else json.dumps(d)
    except Exception: txt=r.text[:300]
    return r.status_code, txt
C="claudetoken-0123456789abcdefghij"; G="chatgpttoken-0123456789abcdefgh"; M="geminitoken-0123456789abcdefghi"
#print("1 claude pc_status main:", call(C,"pc_status",{"device":"main"}))
#print("2 chatgpt system_status:", call(G,"system_status",{}))
#print("3 gemini casper (offline):", call(M,"pc_status",{"device":"casper"}))
#print("4 bad token:", call("x"*30,"pc_status",{}))
#w=call(C,"write_text",{"project":"p","relative_path":"a.txt","content":"hi","expected_sha256":"absent","request_id":"req-000000001"}); print("5 write:", w)
#cid=json.loads(w[1]).get("command_id")
#
#print("6 result:", call(C,"command_result",{"command_id":cid}))
#print("7 health:", call(C,"gateway_health",{}))
