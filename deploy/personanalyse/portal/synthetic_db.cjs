const {PGlite}=require('../portal-table/testnode/node_modules/@electric-sql/pglite'),readline=require('readline');
(async()=>{
const db=new PGlite();
await db.exec(`
CREATE SCHEMA eierskap; CREATE SCHEMA skatt;
CREATE TABLE eierskap.person_arsdata_2025(id integer,n text,ident text,posts integer,n_val integer,val numeric,taxmatch text,income numeric,wealth numeric,wage numeric);
CREATE TABLE eierskap.utenaksjer_2025(LIKE eierskap.person_arsdata_2025);
CREATE TABLE eierskap.merke_2025(id integer,merke text);
CREATE TABLE skatt.skatt_personer(navn text,navn_sok text,fodselsaar integer,antall integer,siste_aar integer);
CREATE TABLE skatt.yrkesoek_2025(navn text,navn_sok text,fodselsaar integer,yrke text,firma text,rolle text,kilder text,koblet boolean,avvik boolean,inntekt numeric,formue numeric,skatt numeric);
CREATE TABLE skatt.skatt_vg(navn_sok text,fodselsaar integer,aar integer,inntekt numeric,formue numeric,skatt numeric,personinntekt_est numeric);
CREATE TABLE skatt.skatt_ba(LIKE skatt.skatt_vg);
INSERT INTO eierskap.person_arsdata_2025 SELECT i,'test '||lpad(i::text,3,'0'),'1970',1,1,i*100,'ok',i*100,i*100,i*1000 FROM generate_series(1,119)i;
INSERT INTO eierskap.utenaksjer_2025 VALUES(120,'test 120','1970',0,0,NULL,NULL,12000,12000,120000);
INSERT INTO eierskap.merke_2025 SELECT i,'NHH · Professor' FROM generate_series(1,120)i;
INSERT INTO skatt.skatt_personer VALUES('Test 001','test 001',1970,1,2025);
INSERT INTO skatt.skatt_vg VALUES('test 001',1970,2025,25,0,10,40);
INSERT INTO skatt.skatt_ba VALUES('test 001',1970,2025,25,0,10,40);
INSERT INTO skatt.yrkesoek_2025 VALUES('Test 001','test 001',1970,'Kjøpmann','REMA 1000',NULL,'E24',true,false,99,99,99);
INSERT INTO skatt.yrkesoek_2025 VALUES('Ukjent Eier','ukjent eier',1980,'Kjøpmann','REMA 1000',NULL,'E24',false,false,700,800,200);
INSERT INTO eierskap.person_arsdata_2025 VALUES(121,'test 002','1970',1,1,999999,NULL,100,100,999999);
INSERT INTO eierskap.merke_2025 VALUES(121,'NHH');
ALTER TABLE eierskap.person_arsdata_2025 ADD COLUMN gain numeric;
ALTER TABLE eierskap.utenaksjer_2025 ADD COLUMN gain numeric;
UPDATE eierskap.person_arsdata_2025 SET gain=val/2;
`);
if(process.env.NHH_FIXTURES)await db.exec(`
INSERT INTO eierskap.person_arsdata_2025 (id,n,ident,posts,n_val,val,taxmatch,income,wealth,wage,gain) VALUES
(201,'kari marie andersen','1980',1,1,200000,'ok',100000,500000,80000,40000),
(202,'ola langt navn','1981',1,1,80000,'ok',1000,2000,1000,5000),
(203,'ola lene navn','1982',1,1,100000,'ok',1000,2000,1000,10000);
INSERT INTO eierskap.merke_2025 VALUES(201,'NHH · Professor'),(202,'NHH · Professor'),(203,'NHH · Professor');
INSERT INTO skatt.yrkesoek_2025 VALUES
('Kari M. Andersen','kari m. andersen',NULL,'professor','NHH',NULL,'K7',false,false,100000,500000,10000),
('Ola L. Navn','ola l. navn',NULL,'professor','NHH',NULL,'K7',false,false,1000,2000,300),
('Kari Andersen','kari andersen',NULL,'professor','NHH',NULL,'K7',false,false,100001,500000,10000);
`);
console.log(JSON.stringify({ready:true}));
const rl=readline.createInterface({input:process.stdin,crlfDelay:Infinity});
for await (const line of rl){try{const q=JSON.parse(line);const r=await db.query(q.sql,q.params);console.log(JSON.stringify({rows:r.rows},(k,v)=>typeof v==='bigint'?String(v):v));}catch(e){console.log(JSON.stringify({error:e.message}));}}
await db.close();
})().catch(e=>{console.error(e);process.exit(1)});
