"""Load hasil transform ETL ke PostgreSQL star schema terpisah: schema etl."""
from __future__ import annotations
import os, time, json, csv
from datetime import datetime, timezone
from pathlib import Path
import pandas as pd
from dotenv import load_dotenv
import psycopg
from transform import ROOT

load_dotenv(ROOT/'.env')
DB={'host':os.getenv('POSTGRES_HOST','localhost'),'port':int(os.getenv('POSTGRES_PORT','5432')),
    'dbname':os.getenv('POSTGRES_DB','db_tubes_iklim'),'user':os.getenv('POSTGRES_USER','postgres'),
    'password':os.getenv('POSTGRES_PASSWORD','postgres')}
DDL='''
CREATE SCHEMA IF NOT EXISTS etl;
CREATE TABLE IF NOT EXISTS etl.dim_date(
 date_key INTEGER PRIMARY KEY, full_date DATE UNIQUE NOT NULL, year SMALLINT NOT NULL,
 quarter SMALLINT NOT NULL, month SMALLINT NOT NULL, day SMALLINT NOT NULL,
 day_of_week SMALLINT NOT NULL, day_name TEXT NOT NULL, is_weekend BOOLEAN NOT NULL);
CREATE TABLE IF NOT EXISTS etl.dim_station(
 station_key BIGSERIAL PRIMARY KEY, station_id TEXT UNIQUE NOT NULL, station_name TEXT,
 region_name TEXT, province_id INTEGER, province_name TEXT, latitude NUMERIC(10,6),
 longitude NUMERIC(10,6), elevation_m NUMERIC(10,2), elevation_zone TEXT);
CREATE TABLE IF NOT EXISTS etl.fct_climate_daily(
 climate_key BIGSERIAL PRIMARY KEY, date_key INTEGER NOT NULL REFERENCES etl.dim_date(date_key),
 station_key BIGINT NOT NULL REFERENCES etl.dim_station(station_key), station_id TEXT NOT NULL,
 tn NUMERIC(8,2), tx NUMERIC(8,2), tavg NUMERIC(8,2), tavg_imputed NUMERIC(8,2), tavg_norm NUMERIC(12,8),
 rh_avg NUMERIC(8,2), rh_avg_imputed NUMERIC(8,2), rh_avg_norm NUMERIC(12,8), rr NUMERIC(10,2),
 ss NUMERIC(8,2), ff_x NUMERIC(8,2), ddd_x NUMERIC(8,2), ff_avg NUMERIC(8,2),
 ddd_car TEXT, ddd_car_code SMALLINT, temp_range NUMERIC(8,2), rain_intensity TEXT,
 humidity_band TEXT, wind_speed_category TEXT, elevation_band TEXT, rainy_day SMALLINT,
 flag_outlier_tavg BOOLEAN, flag_outlier_rh_avg BOOLEAN, flag_outlier_ff_avg BOOLEAN,
 loaded_at TIMESTAMPTZ NOT NULL DEFAULT NOW(), UNIQUE(date_key,station_key));
'''

def _date_key(s: str) -> int: return int(pd.Timestamp(s).strftime('%Y%m%d'))

def load_to_postgres(df: pd.DataFrame, stations: pd.DataFrame) -> dict:
    start=time.perf_counter(); run=datetime.now(timezone.utc).isoformat()
    with psycopg.connect(**DB) as conn:
        with conn.cursor() as cur:
            cur.execute(DDL)
            # Idempoten: truncate hanya tabel ETL, tidak menyentuh schema mart ELT.
            cur.execute('TRUNCATE etl.fct_climate_daily, etl.dim_station, etl.dim_date RESTART IDENTITY CASCADE')
            date_df=df[['date','year','quarter','month','day_of_week','day_name','is_weekend']].drop_duplicates('date').copy()
            date_df['full_date']=pd.to_datetime(date_df.date).dt.date
            date_df['day']=pd.to_datetime(date_df.date).dt.day
            for r in date_df.itertuples(index=False):
                cur.execute('INSERT INTO etl.dim_date(date_key,full_date,year,quarter,month,day,day_of_week,day_name,is_weekend) VALUES(%s,%s,%s,%s,%s,%s,%s,%s,%s)',
                    (_date_key(r.date),r.full_date,int(r.year),int(r.quarter),int(pd.Timestamp(r.date).month),int(r.day),int(r.day_of_week),str(r.day_name),bool(r.is_weekend)))
            for r in stations.itertuples(index=False):
                def val(x): return None if pd.isna(x) else x
                cur.execute('''INSERT INTO etl.dim_station(station_id,station_name,region_name,province_id,province_name,latitude,longitude,elevation_m,elevation_zone)
                    VALUES(%s,%s,%s,%s,%s,%s,%s,%s,%s)''',tuple(val(getattr(r,k,None)) for k in ['station_id','station_name','region_name','province_id','province_name','latitude','longitude','elevation_m','elevation_zone']))
            cur.execute('SELECT station_id,station_key FROM etl.dim_station'); sk={str(a):b for a,b in cur.fetchall()}
            cols=['date','station_id','tn','tx','tavg','tavg_imputed','tavg_norm','rh_avg','rh_avg_imputed','rh_avg_norm','rr','ss','ff_x','ddd_x','ff_avg','ddd_car','ddd_car_code','temp_range','rain_intensity','humidity_band','wind_speed_category','elevation_band','rainy_day','flag_outlier_tavg','flag_outlier_rh_avg','flag_outlier_ff_avg']
            insert='''INSERT INTO etl.fct_climate_daily(date_key,station_key,station_id,tn,tx,tavg,tavg_imputed,tavg_norm,rh_avg,rh_avg_imputed,rh_avg_norm,rr,ss,ff_x,ddd_x,ff_avg,ddd_car,ddd_car_code,temp_range,rain_intensity,humidity_band,wind_speed_category,elevation_band,rainy_day,flag_outlier_tavg,flag_outlier_rh_avg,flag_outlier_ff_avg)
            VALUES(%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)'''
            batch=[]
            for row in df[cols].itertuples(index=False,name=None):
                d,sid,*vals=row
                clean=[]
                for v in vals:
                    if pd.isna(v): clean.append(None)
                    elif hasattr(v,'item'): clean.append(v.item())
                    else: clean.append(v)
                batch.append((_date_key(d),sk[str(sid)],str(sid),*clean))
                if len(batch)>=10000:
                    cur.executemany(insert,batch); batch.clear()
            if batch: cur.executemany(insert,batch)
            cur.execute('SELECT COUNT(*) FROM etl.fct_climate_daily'); fact_count=cur.fetchone()[0]
            cur.execute('SELECT COUNT(*) FROM etl.dim_station'); station_count=cur.fetchone()[0]
            cur.execute('SELECT COUNT(*) FROM etl.dim_date'); date_count=cur.fetchone()[0]
    duration=round(time.perf_counter()-start,3)
    log=ROOT/'logs'/'etl_load_log.csv'; exists=log.exists()
    with log.open('a',newline='',encoding='utf-8') as f:
        w=csv.DictWriter(f,fieldnames=['timestamp','pipeline','stage','table_name','rows','duration_s','status','message'])
        if not exists:w.writeheader()
        for table,n in [('etl.dim_date',date_count),('etl.dim_station',station_count),('etl.fct_climate_daily',fact_count)]:
            w.writerow({'timestamp':run,'pipeline':'ETL','stage':'load','table_name':table,'rows':n,'duration_s':duration,'status':'SUCCESS','message':'PostgreSQL ETL star schema'})
    return {'fact_rows':fact_count,'station_rows':station_count,'date_rows':date_count,'duration_s':duration}

if __name__=='__main__':
    df=pd.read_csv(ROOT/'data/processed/etl_climate_enriched.csv')
    st=pd.read_csv(ROOT/'data/processed/etl_station_dimension.csv')
    print(json.dumps(load_to_postgres(df,st),indent=2))
