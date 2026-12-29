# EyeBond Local для Home Assistant

**Користуєтеся SmartESS, SmartValue чи DESSMonitor?** Із сумісним Wi-Fi-логером EyeBond можна стежити за виробітком панелей, зарядом батареї та споживанням будинку в Home Assistant без хмарного акаунта.

[English](README.md) · [Документація](https://groove-max.github.io/ha-eybond-local/uk/) · [Сумісність](docs/user/COMPATIBILITY.uk.md) · [Допомога](docs/user/HELP.uk.md)

[![Останній реліз](https://img.shields.io/github/v/release/groove-max/ha-eybond-local?label=latest)](https://github.com/groove-max/ha-eybond-local/releases/latest)
[![Validate](https://github.com/groove-max/ha-eybond-local/actions/workflows/validate.yml/badge.svg)](https://github.com/groove-max/ha-eybond-local/actions/workflows/validate.yml)
[![Ліцензія MPL 2.0](https://img.shields.io/badge/License-MPL_2.0-brightgreen.svg)](LICENSE)

<!-- ha-marketplace:exclude-start -->
[![Відкрити EyeBond Local у Marketplace або HACS](https://my.home-assistant.io/badges/marketplace_repository.svg)](https://my.home-assistant.io/redirect/hacs_repository/?owner=groove-max&repository=ha-eybond-local&category=integration)
<!-- ha-marketplace:exclude-end -->

<a id="чи-підходить-інтеграція-для-мого-інвертора"></a>
<a id="що-вміє-інтеграція"></a>

[![Приклад SMG 6200: сонячні панелі дають 2,44 кВт, живлять будинок і заряджають батарею з рівнем заряду 76%](docs/images/rc2-dashboard-uk.png)](docs/images/rc2-dashboard-uk.png)

*Приклад панелі з демонстраційними даними.* Ліворуч — стандартні сутності Home Assistant, праворуч — додаткова [EyeBond Local Card](https://github.com/groove-max/ha-eybond-local-card). [Підключення, пристрої та керування на знімках екрана](docs/user/INTERFACE_SCREENSHOTS.uk.md).

Можливо, додаткове обладнання не знадобиться: *колектором* може бути вбудований модуль Wi-Fi або зовнішній логер. Перед встановленням [перевірте інвертор і колектор](docs/user/COMPATIBILITY.uk.md). Назва застосунку не гарантує, що працюватимуть локальний моніторинг і керування.

| Хочу… | З чого почати |
|---|---|
| Перевірити свій інвертор або логер | [Сумісність](docs/user/COMPATIBILITY.uk.md) · [Каталог моделей](docs/generated/INVERTER_MODEL_CATALOG.generated.md) |
| Встановити інтеграцію або оновитися з RC1 | [Встановлення й перевірка оновлення](docs/user/INSTALLATION.uk.md) |
| Додати колектор, зокрема за маршрутизатором | [Перше підключення](docs/user/GETTING_STARTED.uk.md) · [Віддалені мережі, EN](docs/user/REMOTE_SETUP.md) |
| Знайти відсутній показник або налаштування | [Сенсори та керування, EN](docs/user/RUNTIME_AND_INVERTER.md) · [Shadow Learning](docs/user/LEARNING.uk.md) |
| Відновити показання після розриву | [Усунення проблем](docs/user/TROUBLESHOOTING.uk.md) |

<a id="налаштування"></a>
## Встановлення

**Інтеграція вже є?** [Оновіть її та перевірте автоматизації з RC1](docs/user/INSTALLATION.uk.md#upgrade). Залиште наявний запис і пропустіть кроки першого підключення нижче.

<!-- ha-marketplace:exclude-start -->
У HA 2026.11 і новіших версіях скористайтеся **Налаштування → Marketplace**, у старіших — **HACS**. [Відкрийте EyeBond Local](https://my.home-assistant.io/redirect/hacs_repository/?owner=groove-max&repository=ha-eybond-local&category=integration), за потреби підтвердьте додавання користувацького репозиторію та встановіть інтеграцію. [Інші способи встановлення](docs/user/INSTALLATION.uk.md).
<!-- ha-marketplace:exclude-end -->

Після встановлення перезапустіть HA, якщо система про це попросить. Якщо налаштування не відкриється автоматично, перейдіть до **Налаштування → Пристрої та служби → Додати інтеграцію → EyeBond Local**.

Оберіть мережу, з якої доступний колектор, і запустіть пошук. Додайте знайдений колектор та зачекайте, поки HA визначить інвертор. Перш ніж вмикати керування, порівняйте показання панелей, батареї, навантаження й мережі з дисплеєм.

[Остання опублікована версія](https://github.com/groove-max/ha-eybond-local/releases/latest) · [Опис релізів](https://github.com/groove-max/ha-eybond-local/releases). Навіть у звичайному каналі релізів RC — це кандидат, а не фінальна версія 0.3.0.

### Тестування неопублікованої гілки main

Обирайте `main` для перевірки конкретної зміни. [Замініть увесь компонент і перевірте збірку](docs/user/INSTALLATION.uk.md#testing-main): кілька комітів можуть мати той самий номер версії.

## Чи працюватиме застосунок виробника?

- **Хмара + Home Assistant:** колектор зберігає адресу хмари. HA просить його відкрити окреме локальне з’єднання. Не всі прошивки стабільно підтримують обидва з’єднання.
- **Лише Home Assistant:** колектор підключається безпосередньо до HA. Звичайне передавання даних у хмару припиняється. Перед зміною режиму ознайомтеся з [процедурою перемикання й відновлення, EN](docs/user/COLLECTOR_MANAGEMENT.md).
- **Локальні ESP-колектори** вже підключаються напряму. Адреса хмари виробника їм не потрібна.

**У 0.3 немає Cloud Bridge та постійного опитування через Bluetooth.** Bluetooth можна використати для налаштування Wi-Fi або перевірки сумісного колектора. Для моніторингу потрібне мережеве з’єднання.

## Після налаштування

Спочатку залиште автоматичне опитування. **Режим керування** обирається окремо: **Лише читання** — для моніторингу, **Авто** — для перевірених налаштувань за надійного визначення інвертора й тих, які ви ввімкнули після навчання. **Повний контроль** може відкрити неперевірені параметри, але не додає невідомий протокол і не гарантує успішного запису.

### Навчання пристрою

Немає налаштування, яке працює в застосунку? Спочатку перевірте режим керування та вимкнені сутності інвертора. [Write Controls](docs/user/LEARNING.uk.md) тимчасово змінює маршрут колектора, щоб перевірити додаткові параметри сумісного пристрою. Аналіз лише для читання збирає дані без створення елементів керування. Для звичайної роботи навчання не потрібне.

## Усунення проблем

[Оберіть свій симптом](docs/user/TROUBLESHOOTING.uk.md). З’єднання з Wi-Fi, підтвердження ідентифікатора колектора й актуальні показання інвертора — три окремі перевірки.

### Відома проблема хмарної телеметрії

Якщо HA оновлюється, а застосунок ні, [перевірте режим і час останніх даних](docs/user/TROUBLESHOOTING.uk.md#cloud-updates-stop). У деяких колекторів бувають перерви в оновленні хмари. Зміна режиму чи частіше опитування не є універсальним рішенням.

## Як отримати допомогу

[Опишіть проблему](docs/user/HELP.uk.md), зазначте збірку, модель, часовий пояс і що продовжує працювати. У RC2 за замовчуванням **Налаштувати → Діагностика та сервісні інструменти → Створити архів підтримки** використовує збережені дані. Перегляньте ZIP перед публікацією. Не додавайте паролі й не повторюйте збій живлення заради діагностики.

## Пов'язані проєкти

- [EyeBond Local Card](docs/user/INSTALLATION.uk.md#card) — входить до інтеграції з RC4. Додайте картку на панель без окремого завантаження.
- [ESP EyeBond Collector](https://github.com/groove-max/esp-eybond-collector) — спільнотна прошивка колектора для підтримуваних дротових інверторів. Вона не надає хмарних функцій виробника.
- [iSolar EyeBond USB Bridge](https://github.com/tac2sc/isolar-eybond-bridge-addon) — застосунок Home Assistant для сумісних інверторів SRNE/EASUN із USB. Емулює мережевий колектор EyeBond; перевірено з EASUN iSolar SMX-II.

## Документація

[Документація онлайн](https://groove-max.github.io/ha-eybond-local/uk/) · [Усі посібники](docs/README.md) · [Участь у розробці](CONTRIBUTING.md)

## Ліцензія

[MPL-2.0](LICENSE). Спільнотний проєкт, не пов'язаний офіційно з EyeBond, хмарними застосунками чи виробниками інверторів.
