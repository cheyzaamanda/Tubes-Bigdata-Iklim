"""Enam aturan validasi kualitas data ETL; hasil disimpan sebagai CSV PASS/FAIL."""
from __future__ import annotations
import json
from pathlib import Path
import pandas as pd
from transform import ROOT


def validate_data(df: pd.DataFrame, stations: pd.DataFrame) -> pd.DataFrame:
    checks=[]
    def add(rule, observed, criterion, passed, detail=''):
        checks.append({'rule':rule,'observed':str(observed),'criterion':criterion,'status':'PASS' if passed else 'FAIL','detail':detail})
    dup=int(df.duplicated(['station_id','date']).sum())
    add('Uniqueness check',dup,'Duplikat primary key (station_id, date) = 0',dup==0)
    required=['station_id','date','tavg','rh_avg','rr']
    nulls=int(df[required].isna().sum().sum())
    add('Null check',nulls,'NULL pada station_id, date, tavg, rh_avg, rr = 0',nulls==0)
    range_bad=int(((df.tavg < -10)|(df.tavg>50)|(df.rh_avg<0)|(df.rh_avg>100)|(df.rr<0)).sum())
    add('Range check',range_bad,'tavg -10..50, rh_avg 0..100, rr >= 0',range_bad==0)
    dtype_ok=(pd.api.types.is_numeric_dtype(df.tavg) and pd.api.types.is_numeric_dtype(df.rh_avg)
              and df.date.astype(str).str.match(r'^\d{4}-\d{2}-\d{2}$').all())
    add('Datatype consistency','numeric tavg/rh_avg; date ISO-8601','Tipe numerik dan tanggal YYYY-MM-DD',bool(dtype_ok))
    station_keys=set(stations.station_id.astype(str)); orphans=int((~df.station_id.astype(str).isin(station_keys)).sum())
    add('Referential integrity',orphans,'Semua station_id fakta tersedia pada dimensi stasiun',orphans==0)
    # Distribusi: median sebelum/sesudah menggunakan snapshot kolom asli vs hasil capping.
    # Kolom raw_tavg disimpan sebagai tavg sebelum capping pada transformasi; bandingkan median terhadap batas toleransi 20%.
    summary_path=ROOT/'data'/'processed'/'etl_transform_summary.json'
    summary=json.loads(summary_path.read_text(encoding='utf-8')) if summary_path.exists() else {}
    med_before=summary.get('tavg_median_before'); med_after=summary.get('tavg_median_after')
    relative_change=(abs(med_after-med_before)/abs(med_before)) if med_before not in (None,0) and med_after is not None else 0
    distribution_ok=(med_before is not None and med_after is not None and relative_change<=0.20)
    add('Distribusi data',f'median sebelum={med_before}; sesudah={med_after}; perubahan={relative_change:.2%}',
        'Perubahan median tavg <= 20% setelah cleaning (ambang operasional yang didokumentasikan)',bool(distribution_ok),'Ambang 20% adalah kriteria operasional proyek; evaluasi perubahan distribusi penuh tetap perlu dibahas di laporan.')
    result=pd.DataFrame(checks)
    out=ROOT/'logs'/'etl_validation_results.csv'; out.parent.mkdir(exist_ok=True,parents=True); result.to_csv(out,index=False)
    return result

if __name__=='__main__':
    p=ROOT/'data'/'processed'
    df=pd.read_csv(p/'etl_climate_enriched.csv'); st=pd.read_csv(p/'etl_station_dimension.csv')
    res=validate_data(df,st); print(res.to_string(index=False))
    if (res.status!='PASS').any(): raise SystemExit('Ada validasi ETL yang FAIL')
