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

----------------------------------------------------------------------------------------
具体需求如下： 
1、 通过时间范围（起止日期）和手机号（可同时查询多个），查询在这段时间范围内，这些手机号新收的徒弟数、这些新收的徒弟在这段时间成为有效徒弟的数量，新收的徒孙数，这些新收的徒孙在这段时间成为有效徒弟的数量，表头如下： 
师傅手机号|新徒弟数|新有效徒弟数|新徒孙数|新有效徒孙数 
2、 通过手机号（可同时查询多个）查询用户的徒弟手机号，表头如下： 
师傅手机号|徒弟手机号 
说明：有效徒弟判断标准：时间范围内的新增徒弟，登录天数累计≥3天且登录当天通过认真阅读资讯或观看视频获得30狐币，即为有效徒弟； 


#用户指定时间内每日阅读或观看视频获取30及以上狐币的天数

select uid,count(distinct(dt)) count from (select dt,uid,(sum(if(type='6',coin,0)) + sum(if(type='7',coin,0))) video_coin from bd_wh.sq_fact_integration_daily where dt>=20180525 and dt <=20180530  group by dt,uid) a where a.video_coin >=30 group by uid;

#师傅号 | 徒弟号

select a.mobile master_phone, b.user_id apprentice_phone from (select id,mobile from bd_wh.sq_dim_user where mobile in ('15555572949','15940920871','18911208598','18610140160')) a left join (select user_id,parent_id from bd_wh.sq_fact_master_and_apprentice_daily where dt=20180530) b on a.id=b.parent_id order by a.mobile;

#师傅号|有效徒弟号

select master_phone,apprentice_phone from (select aa.master_phone master_phone, aa.apprentice_phone apprentice_phone,bb.count count from (select a.mobile master_phone, b.user_id apprentice_phone from (select id,mobile from bd_wh.sq_dim_user where mobile in ('17692180705','18833278740','13177782386','18146782373','15633149795','15003334413') ) a left join (select user_id,parent_id from bd_wh.sq_fact_master_and_apprentice_daily where dt=20180531) b on a.id=b.parent_id) aa left join (select uid,count(distinct(dt)) count from (select dt,uid,(sum(if(type='6',coin,0)) + sum(if(type='7',coin,0))) video_coin from bd_wh.sq_fact_integration_daily where dt>=20180525 and dt <=20180531  group by dt,uid) a where a.video_coin >=30 group by uid ) bb on aa.apprentice_phone=bb.uid) cc where  count is not null and count>=3 order by cc.master_phone;

#师傅号 | 徒弟数 | 有效徒弟数

select aa.master_phone,count(1),sum(if(bb.count>=3,1,0)) valid_counts from (select a.mobile master_phone, b.user_id apprentice_phone from (select id,mobile from bd_wh.sq_dim_user where mobile in ('15555572949','15940920871','18911208598','18610140160') ) a left join (select user_id,parent_id from bd_wh.sq_fact_master_and_apprentice_daily where dt=20180530) b on a.id=b.parent_id) aa left join (select uid,count(distinct(dt)) count from (select dt,uid,(sum(if(type='6',coin,0)) + sum(if(type='7',coin,0))) video_coin from bd_wh.sq_fact_integration_daily where dt>=20180525 and dt <=20180530  group by dt,uid) a where a.video_coin >=30 group by uid) bb on aa.apprentice_phone=bb.uid group by aa.master_phone;

#师傅号 | 徒弟数 | 有效徒弟数 | 徒孙数 | 有效徒孙数

select aaaa.master_phone,sum(if(aaaa.apprentice_phone is not null,1,0)),sum(if(aaaa.valid_apprentice_date>=3,1,0)),sum(if(aaaa.apprentice_phone_slave is not null,1,0)),sum(if(aaaa.valid_apprentice_slave_date>=3,1,0)) from (select aaa.master_phone master_phone,aaa.apprentice_phone apprentice_phone,aaa.count valid_apprentice_date,bbb.apprentice_phone_slave apprentice_phone_slave,bbb.count valid_apprentice_slave_date from (select aa.master_phone master_phone ,aa.apprentice_phone apprentice_phone ,bb.count count from (select a.mobile master_phone, b.user_id apprentice_phone from (select id,mobile from bd_wh.sq_dim_user t1 where t1.mobile in ('15555572949','15940920871','18911208598','18610140160') ) a left join (select user_id,parent_id from bd_wh.sq_fact_master_and_apprentice_daily where dt=20180530) b on a.id=b.parent_id) aa left join (select uid,count(distinct(dt)) count from (select dt,uid,(sum(if(type='6',coin,0)) + sum(if(type='7',coin,0))) video_coin from bd_wh.sq_fact_integration_daily where dt>=20180525 and dt <=20180530  group by dt,uid) a where a.video_coin >=30 group by uid) bb on aa.apprentice_phone=bb.uid) aaa left join (select ccc.master_phone_slave master_phone_slave, ccc.apprentice_phone_slave apprentice_phone_slave ,ddd.count count from (select cc.mobile master_phone_slave, dd.user_id apprentice_phone_slave from (select id,mobile from bd_wh.sq_dim_user t2 where t2.mobile in (select b.user_id apprentice_phone from (select id,mobile from bd_wh.sq_dim_user t3 where t3.mobile in ('15555572949','15940920871','18911208598','18610140160')) a left join (select user_id,parent_id from bd_wh.sq_fact_master_and_apprentice_daily where dt=20180530) b on a.id=b.parent_id)) cc left join (select user_id,parent_id from bd_wh.sq_fact_master_and_apprentice_daily where dt=20180530) dd on cc.id=dd.parent_id) ccc left join (select uid,count(distinct(dt)) count from (select dt,uid,(sum(if(type='6',coin,0)) + sum(if(type='7',coin,0))) video_coin from bd_wh.sq_fact_integration_daily where dt>=20180525 and dt <=20180530  group by dt,uid) a where a.video_coin >=30 group by uid) ddd on ccc.apprentice_phone_slave=ddd.uid) bbb on aaa.apprentice_phone=bbb.master_phone_slave) aaaa group by aaaa.master_phone;

