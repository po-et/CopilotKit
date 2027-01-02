package runtime

import (
 "context"
 "encoding/json"
 "fmt"
 "io"
 "net/http"
 "net/http/httptest"
 "strings"
 "sync"
 "testing"
 "time"

 "github.com/gorilla/websocket"
)

func TestPublicMCPInitRetry(t *testing.T) {
 for _,scenario:=range []string{"truncated","version","stateless","healthy"} {
  t.Run(scenario,func(t *testing.T){
   var mu sync.Mutex
   active:=""
   attempts, reads, full:=0,0,0
   deletes:=[]string{}
   service:=httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter,r *http.Request){
    mu.Lock(); defer mu.Unlock()
    if r.Header.Get("Authorization")!="Bearer fixture" {t.Error("missing configured authorization");w.WriteHeader(401);return}
    if r.Method=="DELETE" {
      if active==""||r.Header.Get("Mcp-Session-Id")!=active {t.Error("wrong DELETE");w.WriteHeader(400);return}
      deletes=append(deletes,active);active="";w.WriteHeader(204);return
    }
    var rpc struct{ Method string; ID int }
    if err:=json.NewDecoder(r.Body).Decode(&rpc); err!=nil{t.Error(err);return}
    w.Header().Set("Content-Type","application/json")
    switch rpc.Method{
    case "initialize":
     attempts++
     if active!="" {full++;w.WriteHeader(503);return}
     if scenario!="stateless"{
       active=fmt.Sprintf("session-%d",attempts)
       w.Header().Set("Mcp-Session-Id",active)
     }
     if attempts==1&&(scenario=="truncated"||scenario=="stateless"){
       w.Header().Set("Content-Length","512")
       io.WriteString(w,`{"jsonrpc":"2.0","id":1,"result":`)
       return
     }
     version:="2025-03-26"
     if attempts==1&&scenario=="version" {version="2025-11-25"}
     fmt.Fprintf(w,`{"jsonrpc":"2.0","id":%d,"result":{"protocolVersion":%q,"capabilities":{"resources":{}},"serverInfo":{"name":"cards","version":"1"}}}`,rpc.ID,version)
    case "notifications/initialized":
      w.WriteHeader(202)
    case "resources/read":
      if r.Header.Get("Mcp-Session-Id")!=active {t.Error("read using wrong session")}
      reads++
      fmt.Fprintf(w,`{"jsonrpc":"2.0","id":%d,"result":{"contents":[{"uri":"ui://cards/view","text":"visible"}]}}`,rpc.ID)
    default:t.Errorf("unexpected method %s",rpc.Method);w.WriteHeader(400)
    }
   }))
   defer service.Close()
   run:=func(n int) bool {
     terminal:=make(chan map[string]any,1)
     id:=fmt.Sprintf("run-%d",n)
     url:=socketFixture(t,func(conn *websocket.Conn,frame []any){
      acknowledge(conn,frame)
      if frame[3]=="event" {ev:=object(frame[4]);if ev["type"]=="RUN_FINISHED" {terminal<-object(ev["result"])}}
     })
     platform:=httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter,r *http.Request){
       fmt.Fprintf(w,`{"threadId":"thread","runId":%q,"joinToken":"fixture","messages":[],"thread":{"id":"thread","agentId":"default"}}`,id)
     }))
     defer platform.Close()
     rt,err:=New(Config{
       APIKey:"fixture", APIURL:platform.URL,RunnerURL:url,TelemetryDisabled:true,
       IdentifyUser:func(*http.Request)(User,error){return User{ID:"user",Name:"Test"},nil},
       Agents:map[string]Agent{"default":agentFunc(func(context.Context,map[string]any,func(Event)error)error{t.Error("proxy reached agent");return nil})},
       MCPApps:&MCPAppsConfig{Servers:[]MCPServer{{ServerID:"cards",Type:"http",URL:service.URL,Headers:map[string]string{"Authorization":"Bearer fixture"}}}},
     })
     if err!=nil{t.Fatal(err)}
     defer rt.Close()
     ctx,cancel:=context.WithTimeout(t.Context(),15*time.Second);defer cancel()
     rec:=httptest.NewRecorder()
     payload:=fmt.Sprintf(`{"threadId":"thread","runId":%q,"messages":[],"forwardedProps":{"__proxiedMCPRequest":{"serverId":"cards","method":"resources/read","params":{"uri":"ui://cards/view"}}}}`,id)
     rt.ServeHTTP(rec,httptest.NewRequest("POST","/copilotkit/agent/default/run",strings.NewReader(payload)).WithContext(ctx))
     if rec.Code!=200{t.Fatal(rec.Code)}
     select{case reply:=<-terminal:
      if reply["error"]=="MCP request failed"{return false}
      parts,_:=reply["contents"].([]any)
      if len(parts)!=1||object(parts[0])["text"]!="visible"{t.Fatal("unexpected result",reply)}
      return true
     case <-ctx.Done():t.Fatal("missing terminal result");return false}
   }
   first:=run(1);second:=run(2)
   mu.Lock();defer mu.Unlock()
   t.Logf("SESSION_RETRY %s first=%t second=%t attempts=%d full=%d reads=%d deletes=%v",scenario,first,second,attempts,full,reads,deletes)
   wantDeletes:=2
   if scenario=="stateless" {wantDeletes=0}
   if first!=(scenario=="healthy")||!second||attempts!=2||full!=0||active!=""||len(deletes)!=wantDeletes{t.Error("session lifecycle mismatch")}
  })
 }
}
