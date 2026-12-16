from pipeline import *

if __name__ == '__main__':
    work = ROOT / 'work'
    work.mkdir(exist_ok=True)
    df = prepare_input(ROOT/'hospital_readmissions_30k.csv')
    path = work/'admissions.csv'
    df.to_csv(path, index=False)
    result = run_pipeline(path, work/'local.duckdb', ROOT/'reports')
    print(result)
