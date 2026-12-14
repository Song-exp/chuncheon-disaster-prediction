# 춘천시 재해 취약지역 도출 — 공간 자기상관(LISA) 기반
> 500m 격자 단위로 산사태·침수 위험과 재해대응 취약성을 지수화하고, LISA로 "위험이 몰려 있으면서 대응도 어려운" 지역을 찾아낸 분석

| 기간 | 형태 | 팀 | 내 역할 | 수상 |
|---|---|---|---|---|
| 2024 | 2024 춘천시 빅데이터 분석 경진대회 | 3명 | 팀원 · 데이터 ETL 파이프라인, 위험·취약 지수 3종 설계, LISA 클러스터링 | 🏆 대상 (춘천시장상, 2024.10) |

## 문제
재해 예방 예산은 한정되어 있다. "어디가 위험한가"만으로는 부족하고,
**위험이 공간적으로 몰려 있으면서(hot spot) 동시에 대응 인프라가 부족한 곳**을 골라야 우선순위를 정할 수 있다.

## 결과
| 교차 조건 | 격자 수 |
|---|---|
| 침수 위험 군집 ∩ 재해대응 취약 군집 | **134** |
| 산사태 위험 군집 ∩ 재해대응 취약 군집 | **30** |

여기에 2026–2035 극한강우 전망을 겹쳐 최종 후보를 좁히고, 격자 ID를 행정동 주소로 변환해 현장에서 쓸 수 있는 목록으로 만들었다.

| 침수 LISA 군집 | 침수 × 취약성 교차 |
|---|---|
| ![](docs/images/flood_lisa.png) | ![](docs/images/cross_flood.png) |
| **산사태 LISA 군집** | **산사태 × 취약성 교차** |
| ![](docs/images/landslide_lisa.png) | ![](docs/images/cross_landslide.png) |

## 접근 방법
```
공간 데이터 수집 ──> 500m 격자 결합 ──> 지수 산출 ──> LISA 군집 ──> 교차분석 ──> 강우 필터 ──> 주소 변환
(인프라·지형·토양)     (geopandas)        (산사태·침수·취약성)  (Queen 가중치)
```
1. **격자 피처 만들기** (`notebooks/01_infra_grid_features.ipynb`)
   - 재해대응 인프라 접근성: 보건기관·병원·의원·경찰서·소방서·응급의료시설
   - 물리적 위험: 배수등급·경사도(토양도), 산사태 위험도, 표고점, 불투수율
2. **공간 군집** (`notebooks/02_lisa_clustering.ipynb`)
   - Queen 인접 가중치로 Local Moran's I 계산 → 유의한 High-High 군집만 위험 지역으로 채택
   - 산사태·침수·재해대응 취약성 각각 따로 군집화한 뒤 교차
3. **강우 필터링**: 2026–2035 연도별 극한강우 전망으로 실제 강우 노출이 큰 격자만 남김

## 기술 스택
Python · geopandas · shapely · PySAL(esda, libpysal) · scikit-learn · matplotlib · folium

## 폴더 구조
```
├── notebooks/
│   ├── 01_infra_grid_features.ipynb   # 인프라·지형 데이터 → 격자 피처
│   └── 02_lisa_clustering.ipynb       # LISA 군집 · 교차분석 · 강우 필터
├── data/                              # 격자 단위 가공 데이터 (CSV, 저장소 미포함)
├── scripts/create_sample_data.py      # 대용량 CSV에서 샘플 추출
├── docs/images/                       # README 그림
└── requirements.txt
```

## 실행 방법
```bash
pip install -r requirements.txt
jupyter notebook notebooks/
```
원천 공간 데이터(SHP)는 용량 문제로 포함하지 않았다. 아래 출처에서 받아 노트북 경로에 두면 처음부터 재현할 수 있다.

## 데이터 & 라이선스
- 공간정보: [브이월드 국토정보](https://www.vworld.kr) — 토양 배수등급, 토양 경사도, 표고점
- 불투수율: [환경공간정보서비스](https://egis.mcee.go.kr/intro/land.do) 토지피복도
- 재해대응 인프라 위치, 산사태 위험도, 극한강우 전망: 공공데이터
- 위 공개 데이터를 격자 단위로 가공한 CSV(`data/`)는 저장소에 포함하지 않는다. 노트북은 출력을 비운 상태로 둔다.
