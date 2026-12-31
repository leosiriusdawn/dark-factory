# Write-triage M3 lever replay

Rubric v2.1; baseline arm `f3p`; provenance shipped_prompt_commit `326b773226`, shipped_prompt_sha256 `897885879ce30793ba614b837d1ba28f4732ae8ff27dea41eda65bb1d8fbded5`.
Soak M3 (population): 0.3790 (0.2686–0.4673), 39 of 371 sampled CONFLICT writes hidden.

## Arms

The cost columns include the calls of the arms each arm builds on.

| arm | M3 | M3 95% | ΔM3 vs base | Δ 95% | M1 | M5 | M2 contested | M2 amended | false contests added | M4 | harm Δ | calls/write | p50 s | p95 s | fail-open | USD/1k judged |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| f3p | 0.4141 | 0.3104–0.5018 | — | — | 0.0529 | 0.8686 | 0.8686 | 0.4022–0.4022 | — | 0.4287–0.4295 | 0.1175–0.1180 | 0.8782 | 2.9110 | 4.5960 | 0 | 2.8888 |
| f3p-repeat | 0.4585 | 0.3586–0.5395 | 0.0444 | -0.0062–0.1108 | 0.0639 | 0.8616 | 0.8616 | 0.3919 | -1.0000 | 0.4389 | 0.1500 | 0.8782 | 2.7150 | 4.2350 | 0 | 3.4258 |
| a1-partial-dispute | 0.2739 | 0.1788–0.3675 | -0.1402 | -0.2301–-0.0545 | 0.0308 | 0.8231 | 0.8231 | 0.4392 | 35.2300 | 0.3824 | 0.0406 | 0.8782 | 2.7290 | 4.3920 | 0 | 3.6391 |
| a1-e1-combined | 0.1818 | 0.0982–0.2694 | -0.2323 | -0.3257–-0.1379 | 0.0308 | 0.7996 | 0.7996 | 0.4392 | 60.9700 | 0.3786 | 0.0412 | 0.8782 | 2.7290 | 4.3920 | 0 | 3.6391 |

## Own cost of the arms built on a parent

| arm | parent | calls/write | p50 s | p95 s | fail-open | USD/1k judged |
|---|---|---|---|---|---|---|
| a1-e1-combined | a1-partial-dispute | 0.0000 | — | — | 0 | — |

## Harness checks

| arm | agreement with the soak | 95% | n | fail-open |
|---|---|---|---|---|

| arm | verdict agreement with the baseline | n |
|---|---|---|
| f3p-repeat | 0.9526 | 591 |
| a1-partial-dispute | 0.9120 | 591 |

## Arms left partial

| arm | rows | cases | USD so far | projected USD |
|---|---|---|---|---|

## Classification of the soak M3 hits

39 hits, population weight 202.6100.

### action_changing

| action_changing | n | population |
|---|---|---|
| no | 10 | 45.4700 |
| tied | 5 | 17.2400 |
| yes | 24 | 139.9000 |

### cos_parent_bucket

| cos_parent_bucket | n | population |
|---|---|---|
| 0.60-0.70 | 5 | 39.2200 |
| 0.70-0.80 | 8 | 75.9400 |
| 0.80-0.90 | 17 | 65.2100 |
| <0.60 | 1 | 12.2400 |
| >=0.90 | 7 | 8.7500 |
| unknown | 1 | 1.2500 |

### cross_category

| cross_category | n | population |
|---|---|---|
| false | 25 | 152.1400 |
| true | 14 | 50.4700 |

### dispute_in_child_core

| dispute_in_child_core | n | population |
|---|---|---|
| false | 15 | 117.6600 |
| true | 24 | 84.9500 |

### dispute_kind

| dispute_kind | n | population |
|---|---|---|
| contradiction | 9 | 33.2300 |
| newer_measurement | 11 | 46.7200 |
| outdated_state | 11 | 57.7100 |
| status_overtaken | 8 | 64.9500 |

### home

| home | n | population |
|---|---|---|
| no | 16 | 140.8900 |
| yes | 23 | 61.7200 |

### project

| project | n | population |
|---|---|---|
| dark_factory | 10 | 78.4400 |
| reify | 5 | 17.2400 |
| solar_challenge | 19 | 67.7100 |
| solar_challenge_platform | 5 | 39.2200 |

### route

| route | n | population |
|---|---|---|
| force_stored | 5 | 6.2500 |
| judge | 32 | 193.8600 |
| supersession | 2 | 2.5000 |

### scope

| scope | n | population |
|---|---|---|
| central | 13 | 27.2400 |
| secondary | 25 | 174.1200 |
| tied | 1 | 1.2500 |

### self_declared_correction

| self_declared_correction | n | population |
|---|---|---|
| false | 32 | 182.8700 |
| true | 7 | 19.7400 |

### soak_band

| soak_band | n | population |
|---|---|---|
| judge | 15 | 172.6100 |
| none | 1 | 1.2500 |
| restated | 23 | 28.7500 |

### stratum

| stratum | n | population |
|---|---|---|
| amended-sample | 14 | 171.3600 |
| restated-sample | 25 | 31.2500 |

### via_sibling

| via_sibling | n | population |
|---|---|---|
| false | 19 | 144.6400 |
| none | 1 | 1.2500 |
| true | 19 | 56.7200 |
