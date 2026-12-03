# Лабораторная работа № 1. Анализ Big Data-сценариев и выбор технологий

Вариант 6 — Hospital Readmissions.

Бизнес-сценарий № 3: прогнозирование потребности в больничных ресурсах с учётом повторных госпитализаций.

В блокноте выполнен анализ данных по критериям 5V, сравнение CSV, Parquet и Avro, проверка качества с Great Expectations, расчёт ROI и выбор технологий.

## Как запустить

1. Скачать файл `hospital_readmissions_30k.csv` из [набора данных Hospital Readmission Prediction](https://www.kaggle.com/datasets/siddharth0935/hospital-readmission-predictionsynthetic-dataset).
2. Открыть [блокнот в Google Colab](https://colab.research.google.com/drive/1uNpSE1Qaez2lYOuonb6fVUPee3Pnhs9V?usp=sharing) или загрузить `.ipynb` из этого репозитория в Colab.
3. Выполнить все ячейки. При запросе загрузить CSV-файл.

Используются Python, Pandas, NumPy, Matplotlib, PyArrow, fastavro и Great Expectations.

Данные ненастоящие. Временные показатели и экономический эффект рассчитаны на условных сценариях, так как в исходном наборе отсутствуют даты и финансовые сведения
