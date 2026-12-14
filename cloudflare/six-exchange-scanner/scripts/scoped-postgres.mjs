// Scoped libpq settings; Supavisor Session mode is IPv4 on the existing Free plan.
const direct=/^db\.([a-z0-9]+)\.supabase\.co$/;
const pooler=/^aws-(?:[0-9]+-)?[a-z0-9]+(?:-[a-z0-9]+)+\.pooler\.supabase\.com$/;
const roles=new Set(["scanner_checkpoint_fixture_runner_v1","scanner_checkpoint_live_runner_v1","scanner_checkpoint_live_seed_v1","scanner_checkpoint_journal_writer_v1"]);
export function scopedPgEnv(role,env=process.env){
 const refuse=()=>{throw Error("scoped credentials, Session port and verified TLS required")};
 if(!roles.has(role)||env.PGUSER!==role||env.PGDATABASE!=="postgres"||env.PGSSLMODE!=="verify-full"||!env.PGSSLROOTCERT||!env.PGPASSWORD||(env.PGPORT&&env.PGPORT!=="5432"))refuse();
 const host=env.PGHOST||"",ref=env.SCANNER_CHECKPOINT_PROJECT_REF||"",match=direct.exec(host);
 let username=role;
 if(match){if(ref&&ref!==match[1])refuse();}
 else if(pooler.test(host)){if(!/^[a-z0-9]{20}$/.test(ref))refuse();username=role+"."+ref;}
 else refuse();
 // No fallback, service file, hostaddr, startup options or inherited credentials.
 // The routing suffix belongs only to the login; SQL must still return the bare role.
 return {PATH:env.PATH,PGHOST:host,PGPORT:"5432",PGUSER:username,PGDATABASE:"postgres",PGSSLMODE:"verify-full",PGSSLROOTCERT:env.PGSSLROOTCERT,PGGSSENCMODE:"disable",PGCONNECT_TIMEOUT:"10",PGPASSWORD:env.PGPASSWORD};
}
