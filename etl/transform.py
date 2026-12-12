"""Transform ETL dengan pandas: cleaning, standardisasi, enrichment, dan feature engineering."""
from __future__ import annotations
import json, time
from pathlib import Path
import numpy as np
import pandas as pd
from extract import ROOT, extract_etl_source1, extract_etl_source2, extract_local_json_sources

PROVINCE_BPS = {1:'11',2:'12',3:'13',4:'14',5:'15',6:'16',7:'17',8:'18',9:'19',10:'21',11:'31',12:'32',13:'33',14:'34',15:'35',16:'36',17:'51',18:'52',19:'53',20:'61',21:'62',22:'63',23:'64',24:'71',25:'72',26:'73',27:'74',28:'75',29:'76',30:'81',31:'82',32:'94',33:'91',34:'65'}
WIND = {'C':0,'N':1,'NE':2,'E':3,'SE':4,'S':5,'SW':6,'W':7,'NW':8}


def _snake_columns(df: pd.DataFrame) -> pd.DataFrame:
    out=df.copy(); out.columns=[str(c).strip().lower().replace(' ','_') for c in out.columns]; return out


def _numeric(df: pd.DataFrame, cols: list[str]) -> None:
    for c in cols:
        if c in df: df[c]=pd.to_numeric(df[c].replace('',np.nan),errors='coerce')


def _iqr_cap(series: pd.Series) -> tuple[pd.Series, pd.Series]:
    valid=series.dropna()
    if valid.empty: return series, pd.Series(False,index=series.index)
    q1,q3=valid.quantile([.25,.75]); iqr=q3-q1
    lo,hi=q1-1.5*iqr,q3+1.5*iqr
    flags=(series<lo)|(series>hi)
    return series.clip(lo,hi),flags.fillna(False)


def run_transform(climate: pd.DataFrame|None=None, station: pd.DataFrame|None=None) -> tuple[pd.DataFrame,pd.DataFrame,dict]:
    start=time.perf_counter()
    climate=climate if climate is not None else extract_etl_source1()
    station=station if station is not None else extract_etl_source2()
    elev_json, province_json=extract_local_json_sources()
    c=_snake_columns(climate); s=_snake_columns(station)
    required_c=['date','tn','tx','tavg','rh_avg','rr','ss','ff_x','ddd_x','ff_avg','ddd_car','station_id']
    required_s=['station_id','station_name','region_name','latitude','longitude','region_id','province_id']
    for col in required_c:
        if col not in c: raise ValueError(f'Kolom wajib {col!r} tidak ditemukan pada climate_data.csv. Kolom tersedia: {list(c.columns)}')
    for col in required_s:
        if col not in s: raise ValueError(f'Kolom wajib {col!r} tidak ditemukan pada station_detail.csv. Kolom tersedia: {list(s.columns)}')

    # Data cleaning: tanggal BMKG DD-MM-YYYY, kunci gabungan station_id + date.
    c['station_id']=c.station_id.astype(str).str.strip()
    c['tavg_original_for_profile']=pd.to_numeric(c['tavg'].replace('',np.nan),errors='coerce')
    c['date']=pd.to_datetime(c.date.astype(str).str.strip(),format='%d-%m-%Y',errors='coerce')
    if c.date.isna().any():
        fallback=pd.to_datetime(climate.loc[c.date.isna(),'date'],dayfirst=True,errors='coerce')
        c.loc[c.date.isna(),'date']=fallback
    _numeric(c,['tn','tx','tavg','rh_avg','rr','ss','ff_x','ddd_x','ff_avg'])
    before_rows=len(c); before_dups=int(c.duplicated(['station_id','date']).sum())
    c=c.sort_values(['station_id','date']).drop_duplicates(['station_id','date'],keep='last').copy()
    c=c[c.date.notna() & c.station_id.ne('')].copy()
    # Domain checks; nilai mustahil dijadikan missing sebelum imputasi.
    bounds={'tn':(-10,50),'tx':(-10,50),'tavg':(-10,50),'rh_avg':(0,100),'rr':(0,None),'ss':(0,12),'ff_x':(0,60),'ddd_x':(0,360),'ff_avg':(0,60)}
    for col,(lo,hi) in bounds.items():
        invalid=c[col].notna() & ((c[col]<lo) | ((c[col]>hi) if hi is not None else False))
        c[f'flag_invalid_{col}']=invalid
        c.loc[invalid,col]=np.nan
    invalid_temp=c.tn.notna() & c.tx.notna() & (c.tn>c.tx)
    c['flag_tn_gt_tx']=invalid_temp; c.loc[invalid_temp,['tn','tx']]=np.nan

    # Metadata stasiun dan standardisasi.
    s['station_id']=s.station_id.astype(str).str.strip()
    s['station_name']=s.station_name.astype(str).str.replace(r'\s+',' ',regex=True).str.strip()
    s['region_name']=s.region_name.astype(str).str.replace(r'\s+',' ',regex=True).str.strip()
    _numeric(s,['latitude','longitude','region_id','province_id'])
    s=s.sort_values('station_id').drop_duplicates('station_id',keep='last').copy()
    s['bps_province_code']=s.province_id.map(PROVINCE_BPS)

    # Imputasi median per stasiun, fallback median global; dokumentasi missing sebelum/sesudah.
    missing_before=c[required_c[1:11]].isna().sum().to_dict()
    for col in ['tavg','rh_avg','ff_avg']:
        med=c.groupby('station_id')[col].transform('median')
        c[f'{col}_imputed']=c[col].fillna(med).fillna(c[col].median())
    # Kolom lain tetap mempertahankan nilai asli; median global hanya untuk kolom numerik pendukung.
    for col in ['tn','tx','rr','ss','ff_x','ddd_x']:
        c[col]=c[col].fillna(c[col].median())

    # Outlier IQR capping (flag tetap dipertahankan).
    for col in ['tavg','rh_avg','ff_avg']:
        c[col],c[f'flag_outlier_{col}']=_iqr_cap(c[col])
    c['tavg']=c.tavg.fillna(c.tavg_imputed)
    c['rh_avg']=c.rh_avg.fillna(c.rh_avg_imputed)
    c['ff_avg']=c.ff_avg.fillna(c.ff_avg_imputed)
    # Dua normalisasi Min-Max, nilai asli tetap ada.
    for col in ['tavg','rh_avg']:
        x=c[f'{col}_imputed']; span=x.max()-x.min()
        c[f'{col}_norm']=(x-x.min())/span if pd.notna(span) and span!=0 else 0.0

    c['ddd_car']=c.ddd_car.astype(str).str.upper().str.strip().replace({'':'UNKNOWN','NAN':'UNKNOWN'})
    c['ddd_car_code']=c.ddd_car.map(WIND).fillna(-1).astype('int16')
    c['year']=c.date.dt.year.astype('int16'); c['month']=c.date.dt.month.astype('int8')
    c['day_of_week']=c.date.dt.dayofweek.astype('int8'); c['day_name']=c.date.dt.day_name()
    c['quarter']=c.date.dt.quarter.astype('int8'); c['is_weekend']=c.day_of_week.isin([5,6])

    # Enrichment dengan dua snapshot REST API JSON (elevation dan provinsi).
    elev=pd.DataFrame(elev_json)
    if not elev.empty:
        elev['station_id']=elev.station_id.astype(str).str.strip(); _numeric(elev,['elevation_m'])
        elev=elev[['station_id','elevation_m']].drop_duplicates('station_id',keep='last')
    else: elev=pd.DataFrame(columns=['station_id','elevation_m'])
    provinces=pd.DataFrame(province_json)
    if not provinces.empty:
        provinces=provinces.rename(columns={'id':'bps_province_code','name':'province_name'})
        provinces['bps_province_code']=provinces.bps_province_code.astype(str)
        provinces['province_name']=provinces.province_name.astype(str).str.title()
        provinces=provinces[['bps_province_code','province_name']].drop_duplicates('bps_province_code')
    else: provinces=pd.DataFrame(columns=['bps_province_code','province_name'])
    s=s.merge(elev,on='station_id',how='left',validate='one_to_one')
    s=s.merge(provinces,on='bps_province_code',how='left',validate='many_to_one')
    s['province_name']=s.province_name.fillna('Unknown')
    s['elevation_zone']=np.select([s.elevation_m<100,s.elevation_m<500,s.elevation_m>=500],['dataran_rendah','dataran_menengah','dataran_tinggi'],default='unknown')
    enriched=c.merge(s,on='station_id',how='inner',validate='many_to_one',suffixes=('','_station'))
    # Feature engineering: minimal 5 fitur baru.
    enriched['temp_range']=enriched.tx-enriched.tn
    enriched['rain_intensity']=np.select([enriched.rr<=0,enriched.rr<20,enriched.rr<50],['tidak_hujan','ringan','sedang'],default='lebat')
    enriched['humidity_band']=pd.cut(enriched.rh_avg,[-0.1,60,80,100],labels=['rendah','sedang','tinggi']).astype('string').fillna('unknown')
    enriched['wind_speed_category']=pd.cut(enriched.ff_avg,[ -0.1,5,10,20,100],labels=['tenang','sedang','kencang','sangat_kencang']).astype('string').fillna('unknown')
    enriched['elevation_band']=enriched.elevation_zone
    enriched['rainy_day']=(enriched.rr>0).astype('int8')
    enriched['tavg_anomaly_flag']=enriched.flag_outlier_tavg.astype(bool)
    enriched['date']=enriched.date.dt.strftime('%Y-%m-%d')
    # Ensure booleans are not NaN.
    for col in [x for x in enriched.columns if x.startswith('flag_')]: enriched[col]=enriched[col].fillna(False).astype(bool)

    station_out=s.copy(); station_out['station_id']=station_out.station_id.astype(str)
    outdir=ROOT/'data'/'processed'; outdir.mkdir(parents=True,exist_ok=True)
    enriched.to_csv(outdir/'etl_climate_enriched.csv',index=False)
    station_out.to_csv(outdir/'etl_station_dimension.csv',index=False)
    missing_after=enriched[['tn','tx','tavg','rh_avg','rr','ss','ff_x','ddd_x','ff_avg']].isna().sum().to_dict()
    profile_before=float(c.tavg_original_for_profile.median()) if c.tavg_original_for_profile.notna().any() else None
    profile_after=float(c.tavg.median()) if c.tavg.notna().any() else None
    metrics={'input_rows':before_rows,'duplicate_keys_removed':before_dups,'rows_after_cleaning':len(c),
             'rows_after_join':len(enriched),'station_rows':len(station_out),'missing_before':missing_before,
             'missing_after':missing_after,'join_unmatched_rows':int(len(c)-len(enriched)), 'tavg_median_before':profile_before, 'tavg_median_after':profile_after,
             'duration_s':round(time.perf_counter()-start,3),
             'features_created':['year','month','day_of_week','quarter','is_weekend','temp_range','rain_intensity','humidity_band','wind_speed_category','elevation_band','rainy_day']}
    (outdir/'etl_transform_summary.json').write_text(json.dumps(metrics,indent=2,ensure_ascii=False),encoding='utf-8')
    return enriched,station_out,metrics

if __name__=='__main__':
    _,_,m=run_transform(); print(json.dumps(m,indent=2,ensure_ascii=False))
