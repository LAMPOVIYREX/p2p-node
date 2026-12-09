# Повторная приёмка и изолированная серия

Артефакты относятся к новой сборке после реализации refresh и проверки ожидаемого NodeID. Хэш бинарника хранится в каждом manifest. [Предыдущая серия](../coursework/README.md) хранится отдельно.

- [Сырые JSONL, конфигурации, журналы, дампы и тесты](raw.tar.gz)
- [Контрольный захват](control.pcap) и [подтверждение доставки маркера](capture-summary.json)
- [Исходники](source.tar.gz) и [контрольные суммы](SHA256SUMS)
- [Локальные наблюдения](local/observations.csv), [статистика](local/statistics.csv) и [время lookup](local/lookup_ms.svg)
- По условиям изолированного стенда доступны [базовая статистика](unrestricted/statistics.csv), [IP-ограничение](restricted/statistics.csv) и [netem](netem/statistics.csv).

Двадцать основных прогонов и пять сравнительных приняли все локальные критерии. В трёх дополнительных прогонах достоверно зафиксированы pcap, IPv4-фильтрация и потери qdisc соответственно. Все три вернули код 1 по полному критерию сценария: выбранный держатель не оказался подходящим кандидатом для остановки во время исходящего RPC. При IP-фильтрации также прошли 29 из 30 контрольных lookup. Эти результаты сохранены в исходном виде.

В измерении трафика один неполный или не-JSON логовый ряд в multi-seed-04 исключён и отдельно помечен в `traffic.json`. Для остальных итоговых локальных и изолированных прогонов счётчик `non_json_log_lines` равен нулю. Изолированный захват учитывает пакеты на `cw0`, а подсчёт записей — передачи всех процессов.

## Воспроизведение

```bash
mkdir -p results/audit-export
tar -xzf docs/experiments/audit/raw.tar.gz -C results/audit-export
MPLCONFIGDIR="$PWD/results/matplotlib" python3 scripts/summarize_coursework.py \
  results/audit-export/report results/audit-export/local results/audit-export/random
cp docs/experiments/audit/control.pcap results/audit-export/isolated/
python3 scripts/check_capture.py results/audit-export/isolated
```

Для нового захвата и сетевого эксперимента см. [руководство](../../USERGUIDE.md). Для численных выводов и различий между версиями см. [записку](../../OTCHET_FINAL.md).
