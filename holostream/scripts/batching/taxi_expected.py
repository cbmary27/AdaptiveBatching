import csv, math, datetime

def expected(path,n):
    valid=[]
    def cell(lon,lat):
        return 1<=math.floor((lon+74.913585)/.005986)+1<=300 and 1<=math.floor((41.474937-lat)/.004489)+1<=300
    with open(path) as f:
        for i,r in enumerate(csv.DictReader(f)):
            try:
                d=float(r['trip_distance']); t=int(r['trip_time_in_secs']); p=int(r['passenger_count'])
                ok=0<d<=100 and 0<t<=14400 and 1<=p<=6 and d/(t/3600)<=100 and datetime.datetime.fromisoformat(r['dropoff_datetime'])>datetime.datetime.fromisoformat(r['pickup_datetime']) and cell(float(r['pickup_longitude']),float(r['pickup_latitude'])) and cell(float(r['dropoff_longitude']),float(r['dropoff_latitude']))
            except (ValueError,OverflowError): ok=False
            valid.append(ok)
    q,rem=divmod(n,len(valid)); ids=[i for i,v in enumerate(valid) if v]; tail=[i for i in ids if i<rem]
    return q*len(ids)+len(tail), q*sum(ids)+len(ids)*len(valid)*q*(q-1)//2+sum(tail)+q*len(valid)*len(tail)
