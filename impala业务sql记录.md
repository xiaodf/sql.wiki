#给用户添加did和os

给用户添加上did 
//第一种
CREATE EXTERNAL TABLE `bd_wh.tmp_usergrowth_chaijiaming2018060101`(
  id STRING,
  mobile STRING,
  col1 STRING,
  col2 STRING,
  col3 STRING,
  col4 STRING)
ROW FORMAT SERDE
  'org.apache.hadoop.hive.serde2.lazy.LazySimpleSerDe'  
WITH SERDEPROPERTIES (
  'field.delim'=',',
  'serialization.format'=',')
STORED AS INPUTFORMAT
  'org.apache.hadoop.mapred.TextInputFormat'
OUTPUTFORMAT
  'org.apache.hadoop.hive.ql.io.HiveIgnoreKeyTextOutputFormat' 
LOCATION
  'hdfs://nameservice1/user/bd-warehouse/mydir/zhangchangwei/chaijiaming2018060101' 

impala-shell -i bwcmrm2.heracles.sohuno.com:25003 -d bd_wh -B --output_delimiter "," --print_header -q "
select uu.id,uu.mobile,ww.did,ww.os,uu.col1,uu.col2,uu.col3,uu.col4 from 
(select * from bd_wh.tmp_usergrowth_chaijiaming2018060101) uu left join (
select adid,phone_number,dt,1 flag 
from (select adid,phone_number,dt,row_number() over (partition by phone_number order by dt desc) rnk 
from bd_wh.sq_fact_newadid_phone_channel_daily
) c where c.rnk=1 ) vv on uu.mobile=vv.phone_number 
left join (select phone_meta.os os,uid.adid adid,uid.did did from bd_wh.sq_dim_user_daily where dt=20180531) ww on vv.adid=ww.adid
where ww.did is not null 
and vv.flag is not null" -o ./10009_out.csv
