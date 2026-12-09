# Финальная серия на 21 узле

При неизменных `N=21`, `k=4`, `ALPHA=3`, `R=3` выполнены 20 основных локальных запусков, пять сравнительных запусков со случайным выбором ретрансляторов и 20 изолированных запусков netem. Во всех четырёх режимах netem по пять независимых запусков и 150 контрольных lookup. Основная серия, сравнение, серия netem и отдельный pcap используют один бинарник, идентифицируемый SHA-256 в manifest. Репетиция из распакованного исходного архива хранится отдельно под `clean-smoke/`.

- [Сырые JSONL, конфигурации, журналы, дампы и тесты](raw.tar.gz)
- [Исходники](source.tar.gz), [контрольные суммы](SHA256SUMS) и [сравнение сериализации](codec-sizes.md)
- [Контрольный pcap](control.pcap) и [проверка маркера](capture-summary.json)
- [Локальные наблюдения](local/observations.csv), [локальная статистика](local/statistics.csv) и [график установившейся доставки](local/warm_message_ms.svg)
- [Наблюдения netem](netem/observations.csv), [статистика netem](netem/statistics.csv), графики [lookup](netem/lookup_ms.svg), [доставки](netem/warm_message_ms.svg), [восстановления](netem/delivery_recovery_ms.svg) и [goodput](netem/goodput_512KiB_MiB_s.svg)

## Итог испытаний

Все 20 локальных, пять сравнительных и 20 netem-прогонов выполнили сценарий. Запуски `full/unrestricted`, `full/restricted` и `full/netem` также прошли. В ограниченном варианте 30 обычных поисков прошли критерий, специальная проба запрещённой пары нашла контакт без ответа, специальная проба разрешённой пары получила ответ. Обе дополнительные пробы сохранены вне выборки из 30.

В предыдущей редакции `results/coursework-v4/netem/` один прогон delay не выполнил инъекцию кандидата. В журнале сохранился ответ того узла, который был выбран для остановки. Исправление ожидания фактического состояния SIGSTOP проверено серией `netem-verified/` на той редакции и итоговой серией этой сборки. Первая и повторная редакции хранятся раздельно.

## Воспроизведение анализа и захвата

```bash
mkdir -p results/final-export
tar -xzf docs/experiments/final/raw.tar.gz -C results/final-export
MPLCONFIGDIR="$PWD/results/matplotlib" python3 scripts/summarize_coursework.py \
  results/final-export/local-report results/final-export/local results/final-export/random
MPLCONFIGDIR="$PWD/results/matplotlib" python3 scripts/summarize_netem.py \
  results/final-export/netem-report results/final-export/network
cp docs/experiments/final/control.pcap results/final-export/network/full/
python3 scripts/check_capture.py results/final-export/network/full
```

Для воспроизведения нового захвата и запусков см. [руководство](../../USERGUIDE.md), для методики, чисел и границ выводов — [пояснительную записку](../../OTCHET_FINAL.md). В архив включены результаты проверок IP-пар, файлы состояний qdisc и результаты контрольных операций по каждому параметру. Секретные ключи и локальные каталоги состояния исходных запусков исключены.
