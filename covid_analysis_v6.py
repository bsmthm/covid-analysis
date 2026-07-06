# -*- coding: utf-8 -*-
import sys
reload(sys)
sys.setdefaultencoding('utf-8')

from pyspark import SparkContext, SparkConf

conf = SparkConf().setAppName("CovidAnalysis")
sc = SparkContext(conf=conf)

lines = sc.textFile('/user/cloudera/covid-data.csv')
header = lines.first()
data = lines.filter(lambda line: line != header)

def parse_line(line):
    parts = []
    current = ''
    in_quotes = False
    for char in line:
        if char == '"':
            in_quotes = not in_quotes
        elif char == ',' and not in_quotes:
            parts.append(current)
            current = ''
        else:
            current += char
    parts.append(current)
    return parts

parsed_data = data.map(parse_line)

def extract_fields(parts):
    try:
        iso_code = parts[0].strip()
        location = parts[2].strip()
        date = parts[3].strip()
        total_cases = parts[4].strip()
        new_cases = parts[5].strip()
        population = parts[44].strip()
        
        if not total_cases or not population or total_cases == '' or population == '':
            return None
            
        return (iso_code, location, date, 
                float(total_cases) if total_cases else 0.0,
                float(new_cases) if new_cases else 0.0,
                float(population) if population else 0.0)
    except:
        return None

valid_data = parsed_data.map(extract_fields).filter(lambda x: x is not None)

print("=" * 60)
print(u"Задание 1: 15 стран с наибольшим процентом переболевших на 31 марта")
print("=" * 60)

mar31_data = valid_data.filter(lambda x: x[2] == '2021-03-31')

def calc_percent(row):
    iso_code, location, date, total_cases, new_cases, population = row
    if population > 0:
        percent = (total_cases / population) * 100
    else:
        percent = 0.0
    return (iso_code, location, round(percent, 2))

top15_recovered = mar31_data.map(calc_percent) \
    .sortBy(lambda x: x[2], ascending=False).take(15)

print(u"\nТоп-15 стран с наибольшим процентом переболевших:")
print(u"iso_code | Страна | % переболевших")
print("-" * 60)
for item in top15_recovered:
    print(u"{0} | {1} | {2}%".format(item[0], item[1], item[2]))

print("\n" + "=" * 60)
print(u"Задание 2: Топ-10 стран с максимальным кол-вом новых случаев за последнюю неделю марта 2021")
print("=" * 60)

week_dates = ['2021-03-25', '2021-03-26', '2021-03-27', '2021-03-28', 
              '2021-03-29', '2021-03-30', '2021-03-31']

week_data = valid_data.filter(lambda x: x[2] in week_dates)

weekly_cases = week_data.map(lambda x: ((x[0], x[1]), x[4])) \
    .reduceByKey(lambda a, b: a + b)

top10_weekly = weekly_cases.sortBy(lambda x: x[1], ascending=False).take(10)

print(u"\nТоп-10 стран по новым случаям за последнюю неделю марта:")
print(u"Страна | Кол-во новых случаев")
print("-" * 60)
counter = 1
for item in top10_weekly:
    location = item[0][1]
    cases = int(item[1])
    print(u"{0}. {1} | {2}".format(counter, location, cases))
    counter += 1

print("\n" + "=" * 60)
print(u"Задание 3: Изменение случаев в России за последнюю неделю марта 2021")
print("=" * 60)

russia_data = valid_data.filter(lambda x: x[1] == 'Russia' and x[2] in week_dates)

russia_sorted = russia_data.map(lambda x: (x[2], x[4])) \
    .sortByKey() \
    .collect()

print(u"\nИзменение случаев в России за последнюю неделю марта:")
print(u"Дата | Случаев вчера | Случаев сегодня | Дельта")
print("-" * 60)

for i in range(1, len(russia_sorted)):
    prev_date, prev_cases = russia_sorted[i-1]
    curr_date, curr_cases = russia_sorted[i]
    delta = int(curr_cases - prev_cases)
    print(u"{0} | {1} | {2} | {3}".format(curr_date, int(prev_cases), int(curr_cases), delta))

print("\n" + "=" * 60)
print(u"Сохранение результатов в файлы...")
print("=" * 60)

top15_recovered_rdd = sc.parallelize(top15_recovered)
top15_recovered_rdd.map(lambda x: u"{0},{1},{2}".format(x[0], x[1], x[2]).encode('utf-8')) \
    .saveAsTextFile('/user/cloudera/output/task1_recovered_percent')

top10_weekly_rdd = sc.parallelize(top10_weekly)
top10_weekly_rdd.map(lambda x: u"{0},{1}".format(x[0][1], int(x[1])).encode('utf-8')) \
    .saveAsTextFile('/user/cloudera/output/task2_weekly_cases')

russia_delta_rdd = sc.parallelize(russia_sorted)
russia_delta_rdd.map(lambda x: u"{0},{1}".format(x[0], int(x[1])).encode('utf-8')) \
    .saveAsTextFile('/user/cloudera/output/task3_russia_cases')

print(u"\nРезультаты сохранены в /user/cloudera/output/")
print(u"Завершение работы...")
sc.stop()