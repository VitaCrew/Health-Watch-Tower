# Data Catalog

[Records you log](#records-you-log) · [Device data](#device-data) · [Cloud connections](#cloud-connections) · [File imports](#file-imports) · [Clinical records](#clinical-records) · [Food and medication reference data](#food-and-medication-reference-data)

The tables describe the implemented ingestion and read paths. Available data depends on the device, account, and consent scope. Verification with production accounts and physical devices varies by provider.

### Records You Log

| Data | What you record |
| --- | --- |
| Workout plans and completed sets | Exercise, target sets, repetitions and weight, completed sets, repetitions and weight, and the linked plan item |
| Meals and nutrition | Food name, amount consumed, calories, carbohydrates, protein, fat, and daily intake totals |
| Water intake | Amount, time, and daily intake total |
| Medication | Scheduled doses and responses indicating whether each dose was taken or skipped |

### Device Data

| Source | Data collected | Connection requirements |
| --- | --- | --- |
| **Apple HealthKit** | Steps, distance, elevation, energy, walking, running, cycling, swimming, diving, snow sports, wheelchair metrics, workout intensity, GPS routes, sleep stages, breathing disturbances, heart rate, HRV, heart rate recovery, VO₂ max, oxygen saturation, lung function, body composition, blood pressure, blood glucose, body temperature, blood alcohol, water, nutrients, mindfulness, and device-recorded noise, daylight, and UV exposure | Read access on iPhone or Apple Watch |
| **Android Health Connect** | Steps, distance, energy, floors climbed, elevation change, activity intensity, workouts, sets, routes, speed, power, cadence, wheelchair activity, sleep, heart rate, HRV, respiratory rate, oxygen saturation, VO₂ max, body composition, blood glucose, blood pressure, body temperature, skin temperature, basal metabolic rate, water, nutrients, and mindfulness | Compatible Android device, syncing app, and read consent for each data type |
| **Samsung Health Data SDK** | Steps, daily activity and goals, workouts and GPS routes, Energy Score, sleep stages and scores, heart rate, oxygen saturation, body composition, blood pressure, blood glucose, body temperature, skin temperature, meals, water, and heart rhythm alerts and sleep apnea records from supported devices | App with the SDK and consent for each data type. Rhythm and sleep apnea data require SDK 1.1 and a supported device. |

### Cloud Connections

| Source | Data collected | Connection requirements |
| --- | --- | --- |
| **Google Health** · Fitbit, Pixel Watch | Steps, distance, energy, floors, elevation, activity intensity, sedentary time, heart rate and heart rate zones, HRV, oxygen saturation, sleep stages, breathing, workouts, swim splits, TCX routes, VO₂ max, height, weight, body fat, blood glucose, and body temperature. Separate permissions cover ECG, rhythm alerts, meals, and water intake. | Approved Google Health project and OAuth |
| **Garmin Connect Personal** | Workouts, raw FIT files, heart rate, sleep and stages, provider daily summaries, menstrual cycle, symptoms, and related records | Personal API key |
| **Garmin Health** · Business integration | Daily and interval activity, Move IQ, workout details and FIT files, sleep and naps, heart rate, overnight HRV, respiratory rate, oxygen saturation, stress, Body Battery, body composition, blood pressure, VO₂ max, skin temperature deviation, and supported menstrual cycle records | Garmin partner approval and user OAuth |
| **Oura** | Sleep stages, heart rate, HRV, workouts, activity, sleep, readiness, stress, resilience, recommended bedtime, and Rest Mode. Depending on permissions, oxygen saturation, breathing disturbances, cardiovascular age, VO₂ max, and guided sessions. | Oura OAuth and consent for each data type |
| **WHOOP** | Sleep and workout details, cycles and recovery, steps, energy expenditure, and body measurements | WHOOP OAuth |
| **Polar** | Workout details, heart rate zones, training load, FIT files, sleep, Nightly Recharge, SleepWise, daily activity, continuous heart rate, Elixir body temperature, skin temperature, contact, ECG, oxygen saturation, and physical and training profiles | Polar Flow and AccessLink OAuth |
| **Suunto** | Workouts and FIT files, sleep and naps, daily steps, active energy, heart rate, HRV, oxygen saturation, and recovery records | OAuth and a developer subscription key |
| **COROS** | Workouts, multisport sessions, FIT files, daily activity, resting and sleeping heart rate, HRV, and sleep and nap details where authorized | Partner approval and a user token |
| **Withings** | Sleep stages, snoring, breathing, HRV time series, workouts, daily activity, body composition, blood pressure, blood glucose, body temperature, oxygen saturation, ECG waveforms, pulse wave velocity, vascular age, VO₂ max, basal metabolic rate, and U-Scan urine metrics | Withings OAuth and measurement permissions |
| **Ultrahuman** | Sleep sessions, stages, and efficiency, daily activity, timestamped heart rate, HRV, temperature, steps, and daily ring metrics | Partner OAuth |
| **Sensor Bio** | Sleep and stages, heart rate, HRV, oxygen saturation, respiratory rate, recovery details, steps, distance, calories, daily scores, and workouts | Account with data and OAuth |
| **Strava** | Workout sessions | Activity read permission |
| **Hevy** | Workouts, sets, repetitions, and weight | Hevy API key |
| **Liftosaur** | Workout dates and exercises, raw Liftoscript, and supported basic set records | Liftosaur API key |
| **Intervals.icu** | Workout sessions, FIT files, steps, weight, resting heart rate, HRV, sleep, recovery, and training load | OAuth or a personal API key for testing |

### File Imports

| Source | Data imported | Format |
| --- | --- | --- |
| **Apple Health export** | Activity, heart rate, sleep, workouts, body composition, biometrics, nutrition, water intake, original workout statistics, and associated GPS routes | `export.xml` or ZIP. GPX routes are imported when included in the ZIP. |
| **Strong** | Past workouts, exercises, sets, repetitions, and weight | Strong CSV |
| **Hevy** | Past workouts, exercises, sets, repetitions, and weight | Hevy CSV |

**FIT** files from supported providers can include sessions, laps, segments, swim lengths, heart rate, HRV, speed, power, GPS, sets, sensor data, and events. [Workout CSV import example](https://github.com/VitaCrew/Health-Watch-Tower/blob/main/example/workout-csv-import.md)

### Clinical Records

| Source | Data imported | Connection requirements |
| --- | --- | --- |
| **Connected clinical data provider** | Patient linkage, diagnoses and conditions, test and observation results, allergies and intolerances, and prescription requests | Verified patient linkage, write consent, and configuration for the supported FHIR R4 format and KR Core profiles |

The clinical data import path is implemented. Integration with a live provider account remains unverified.

### Food and Medication Reference Data

| Source | Data available | How to look it up |
| --- | --- | --- |
| **MFDS Food Composition Data** | Korean food names, reference quantities, calories, and nutrients | Search by food name with a Public Data Portal API key |
| **MFDS Medication Information Service** | Public product information including product name, manufacturer, indications, directions, precautions, interactions, and adverse reactions | Search by product name with a Public Data Portal API key |
| **Open Food Facts** | Packaged food names, barcodes, and nutrition information supplied by the provider | Search by barcode |
| **USDA FoodData Central** | Food names, reference quantities, and nutrients | Search by food name with a USDA API key |
