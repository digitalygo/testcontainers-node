const { execFileSync }=require('node:child_process');
const env=process.env;
const {GenericContainer,Wait}=require(env.TC_DB_BASE+'/packages/testcontainers/build');
async function main(){
 const k=env.TC_DB_KIND,p=Number(env.TC_DB_PORT);
 let c=new GenericContainer(env.TC_DB_IMAGE).withName(env.TC_DB_NAME).withExposedPorts(p).withWaitStrategy(Wait.forLogMessage(k==='redis'?'Ready to accept connections':'database system is ready to accept connections'));
 if(k==='redis') c=c.withCommand(['redis-server','--requirepass',env.TC_DB_SECRET]);
 else c=c.withEnvironment({POSTGRES_USER:'smokeuser',POSTGRES_PASSWORD:env.TC_DB_SECRET,POSTGRES_DB:'smokedb'});
 const s=await c.start();
 try { execFileSync(env.TC_DB_PY,[env.TC_DB_PROBE,k,String(s.getMappedPort(p))],{stdio:'inherit'}); }
 finally { await s.stop(); }
}
main().catch(e=>{ console.error(e.message); process.exitCode=1; });
