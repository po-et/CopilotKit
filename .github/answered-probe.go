package runtime

import (
 "context"
 "encoding/json"
 "fmt"
 "io"
 "net/http"
 "net/http/httptest"
 "strings"
 "testing"
 "time"

 "github.com/gorilla/websocket"
)

func TestPublicAgentAnsweredCall(t *testing.T) {
 for _,tc:=range []struct{name, oldID, resultID, currentID, args string; want int}{
  {"already_answered","call-1","call-1","call-1",`{"order_id":22}`,0},
  {"already_answered_empty","call-1","call-1","call-1","{}",0},
  {"still_pending","call-1","","call-1",`{"order_id":22}`,1},
  {"fresh_id","call-1","call-1","call-2",`{"order_id":22}`,1},
  {"unrelated_result","call-1","other","call-1",`{"order_id":22}`,1},
 }{
  t.Run(tc.name,func(t *testing.T){
   messages:=[]any{map[string]any{"id":"message-1","role":"assistant","toolCalls":[]any{map[string]any{"id":tc.oldID,"type":"function","function":map[string]any{"name":"lookup","arguments":tc.args}}}}}
   if tc.resultID!=""{messages=append(messages,map[string]any{"id":"message-2","role":"tool","toolCallId":tc.resultID,"content":"store-ok"})}
   messages=append(messages,map[string]any{"id":"message-3","role":"user","content":"continue"})
   body,_:=json.Marshal(map[string]any{"messages":messages,"threadId":"thread","runId":"run"})
   results:=make(chan string,4)
   snapshots:=make(chan string,4)
   calls:=make(chan string,2)
   complete:=make(chan struct{},1)
   upstream:=httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter,r *http.Request){
    var req struct{Method string;ID int;Params struct{Name string;Arguments json.RawMessage}}
    if err:=json.NewDecoder(r.Body).Decode(&req); err!=nil {t.Error(err);return}
    var result string
    switch req.Method{
    case "initialize":
     result=`{"protocolVersion":"2025-03-26","capabilities":{"tools":{}},"serverInfo":{"name":"orders","version":"1"}}`
    case "notifications/initialized":
     w.WriteHeader(202);return
    case "tools/list":
     result=`{"tools":[{"name":"lookup","inputSchema":{"type":"object","properties":{"order_id":{"type":"integer"}}},"_meta":{"ui":{"resourceUri":"ui://orders/detail"}}}]}`
    case "tools/call":
     if req.Params.Name!="lookup" {t.Errorf("unexpected name %q",req.Params.Name)}
     calls<-string(req.Params.Arguments)
     result=`{"content":[{"type":"text","text":"ok"}]}`
    default:
     t.Errorf("unexpected method %s",req.Method);return
    }
    w.Header().Set("Content-Type","application/json")
    fmt.Fprintf(w,`{"jsonrpc":"2.0","id":%d,"result":%s}`,req.ID,result)
   }))
   defer upstream.Close()

   agent:=httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request){
    b,err:=io.ReadAll(r.Body);if err!=nil||!strings.Contains(string(b),"lookup") {t.Error("discovered tool not forwarded");return}
    if tc.resultID!=""&&!strings.Contains(string(b),"store-ok"){t.Error("prior result was missing at agent")}
    w.Header().Set("Content-Type","text/event-stream")
    n:=len(tc.args)/2
    for _,event:=range []Event{
     {"type":"RUN_STARTED","runId":"run","threadId":"thread"},
     {"type":"TOOL_CALL_START","toolCallId":tc.currentID,"toolCallName":"lookup"},
     {"type":"TOOL_CALL_ARGS","toolCallId":tc.currentID,"delta":tc.args[:n]},
     {"type":"TOOL_CALL_ARGS","toolCallId":tc.currentID,"delta":tc.args[n:]},
     {"type":"TOOL_CALL_END","toolCallId":tc.currentID},
     {"type":"RUN_FINISHED","runId":"run","threadId":"thread"},
    }{
     raw,_:=json.Marshal(event)
     fmt.Fprintf(w,"data: %s\n\n",raw)
    }
   }))
   defer agent.Close()
   url:=socketFixture(t,func(conn *websocket.Conn,frame []any){
    acknowledge(conn,frame)
    if frame[3]!="event"{return}
    ev:=object(frame[4])
    switch ev["type"]{
    case "RUN_FINISHED":complete<-struct{}{}
    case "TOOL_CALL_RESULT":results<-str(ev["toolCallId"])
    case "ACTIVITY_SNAPSHOT":snapshots<-str(ev["activityType"])
    }
   })
   platform:=httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter,r *http.Request){
    io.WriteString(w,`{"threadId":"thread","runId":"run","joinToken":"fixture","messages":[],"thread":{"id":"thread","agentId":"default"}}`)
   }))
   defer platform.Close()
   rt,err:=New(Config{
    APIKey:"fixture",APIURL:platform.URL,RunnerURL:url,TelemetryDisabled:true,
    IdentifyUser:func(*http.Request)(User,error){return User{ID:"user",Name:"Example"},nil},
    Agents:map[string]Agent{"default":&HTTPAgent{URL:agent.URL}},
    MCPApps:&MCPAppsConfig{Servers:[]MCPServer{{Type:"http",URL:upstream.URL}}},
   })
   if err!=nil{t.Fatal(err)}
   defer rt.Close()
   ctx,cancel:=context.WithTimeout(t.Context(),10*time.Second)
   defer cancel()
   rec:=httptest.NewRecorder()
   rt.ServeHTTP(rec,httptest.NewRequest(http.MethodPost,"/copilotkit/agent/default/run",strings.NewReader(string(body))).WithContext(ctx))
   if rec.Code!=200{t.Fatalf("run status %d",rec.Code)}
   select{case <-complete:case <-ctx.Done():t.Fatal("missing final event")}
   t.Logf("PUBLIC_MCP %s tools/call=%d results=%d snapshots=%d expected=%d",tc.name,len(calls),len(results),len(snapshots),tc.want)
   if len(calls)!=tc.want||len(results)!=tc.want||len(snapshots)!=tc.want {t.Errorf("wrong number of MCP dispatches for %s",tc.name);return}
   if tc.want==1 && (<-calls!=tc.args||<-results!=tc.currentID||<-snapshots!="mcp-apps"){t.Errorf("wrong arguments or result for %s",tc.name)}
  })
 }
}
