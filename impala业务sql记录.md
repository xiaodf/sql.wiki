#给用户添加did和os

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

--------------------------------------------------------------------------------------------------------

#需提取5月1日、8日、15日三日活跃用户的阅读文章数，观看视频数，读文章进贡狐币数，看视频进贡狐币数，师傅手机号等几个信息。

#(徒弟号码，阅读图文数,阅读视频数)
select UID.phone_number,sum(if(Entity_Detail.Content_Type='1',1,0)),sum(if(Entity_Detail.Content_Type='3',1,0)) from bd_wh.sq_raw_log where dt=20180501 group by UID.phone_number

#(徒弟号码，阅读文章进贡狐币数,阅读视频进贡狐币数)
select uid,sum(if(type='6',coin,0)) article_coin,sum(if(type='7',coin,0)) video_coin from bd_wh.sq_fact_integration_daily where dt=20180501 group by uid limit 10;

#查出师傅号码
select a.user_id,b.mobile from (select user_id,parent_id from bd_wh.sq_fact_master_and_apprentice_daily where dt=20180501 and parent_id!='0') a left join (select id,mobile from bd_wh.sq_dim_user ) b on a.parent_id=b.id limit 100;

#(徒弟号码，阅读文章进贡狐币数，师傅号码)
select bb.uid,bb.coin,cc.mobile from (select uid,type,coin from (select uid,type,sum(coin)*2 coin from bd_wh.sq_fact_integration_daily where dt=20180501 group by type,uid) b where b.type='6') bb
left join (select a.user_id,b.mobile from (select user_id,parent_id from bd_wh.sq_fact_master_and_apprentice_daily where dt=20180501 and parent_id!='0') a left join (select id,mobile from bd_wh.sq_dim_user ) b on a.parent_id=b.id ) cc
on bb.uid = cc.user_uid;

#(徒弟号码，阅读视频进贡狐币数，师傅号码)
select bb.uid,bb.coinu,cc.mobile from (select uid,type,coin from (select uid,type,sum(coin)*2 coin from bd_wh.sq_fact_integration_daily where dt=20180501 group by type,uid) b where b.type='7') bb
left join (select a.user_id,b.mobile from (select user_id,parent_id from bd_wh.sq_fact_master_and_apprentice_daily where dt=20180501 and parent_id!='0') a left join (select id,mobile from bd_wh.sq_dim_user ) b on a.parent_id=b.id ) cc
on bb.uid = cc.user_id;

#(徒弟号码，阅读图文数,阅读视频数，阅读文章进贡狐币数，阅读视频进贡狐币数，师傅号码)
select aaa.phone_number,aaa.article_count,aaa.video_count,if(bbb.parent_id is not NULL,bbb.article_coin*2,0) article_coin,if(bbb.parent_id is not NULL,bbb.video_coin*2,0) video_coin,bbb.parent_id,bbb.mobile from
(select UID.phone_number phone_number,sum(if(Entity_Detail.Content_Type='1',1,0)) article_count,sum(if(Entity_Detail.Content_Type='3',1,0)) video_count from bd_wh.sq_raw_log where dt=20180501 group by UID.phone_number) aaa right join
(select bb.uid uid,bb.article_coin article_coin,bb.video_coin video_coin,cc.parent_id,cc.mobile mobile from (select uid,sum(if(type='6',coin,0)) article_coin,sum(if(type='7',coin,0)) video_coin from bd_wh.sq_fact_integration_daily where dt=20180501 group by uid) bb
left join (select a.user_id,a.parent_id,b.mobile from (select user_id,parent_id from bd_wh.sq_fact_master_and_apprentice_daily where dt=20180501 and parent_id!='0') a left join (select id,mobile from bd_wh.sq_dim_user ) b on a.parent_id=b.id ) cc
on bb.uid = cc.user_id) bbb on aaa.phone_number=bbb.uid
