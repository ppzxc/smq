# 0.1.0 릴리스 검증

0.1.0을 공개하기 전에 이 문서의 검사를 실행한다. PR마다 비용이 작은 검사를 돌린다. 릴리스 후보에서는 soak, benchmark, 배포 아티팩트 검사를 한 번 실행하고 결과 파일을 릴리스 이슈에 첨부한다.

## 지원 범위

릴리스 노트에 아래 조건을 적는다.

- JDK 25를 Linux 또는 Windows의 로컬 파일시스템에서 사용한다.
- JVM 하나가 SQLite 파일 하나를 연다. 두 번째 열기는 `StorageLockedException`으로 실패한다.
- 전달 보장은 at-least-once다. 핸들러는 멱등하게 만든다.
- 기본 내구성은 `PROCESS_CRASH`다. `POWER_LOSS`는 fsync를 지키는 저장 장치에서만 보장한다.
- `maxDeliveries` 기본값은 무제한이다. 최대 전달 횟수를 정하면 dead letter 큐도 정해야 한다.
- `counts()`는 기록한 상태 전환을 따라 센 근사값이다.
- 인메모리 저장소는 스냅샷을 지원하지 않는다.

## PR 검사

PR마다 아래 명령을 실행한다.

```sh
./gradlew check
```

Linux CI는 변경 직전의 `main`을 기준으로, 릴리스 워크플로는 최신 GitHub Release를 기준으로 `apiCompatibility`를 실행한다. 공개 API를 깨뜨리는 변경에는 [ADR 0023](../adr/0023-public-api-breaking-changes-require-approval.md)의 `api-break-approved` 라벨이 필요하다. Windows CI는 로컬 NTFS에서 `./gradlew check`를 실행한다.

PR 검사에 soak, benchmark, 전체 변이 테스트를 넣지 않는다.

## 정기 검사

일일 변이 테스트는 `.github/workflows/test-mutation-daily.yml`이 실행한다. 임계값은 [ADR 0022](../adr/0022-mutation-testing-runs-daily-per-area.md)에 있다. TLA+ 검사는 `.github/workflows/verify-tla.yml`이 실행한다.

릴리스 후보 전에 TLA+ 검사를 직접 실행한다.

```sh
docs/verification/tla/check.sh
docs/verification/tla/check-mutations.sh
```

변이 테스트 점수는 영역별 임계값 이상이어야 한다. TLA+ 동기화 지점은 `.agents/skills/verify-sqlite-lease/SKILL.md`의 코드 대응표와 같아야 한다.

## 릴리스 후보 검사

아래 명령을 실행한다.

```sh
SOAK_SECONDS=86400 \
BENCHMARK_SECONDS=3 \
BENCHMARK_ROUNDS=3 \
CRASH_ROUNDS=5 \
docs/verification/check-release.sh
```

결과 파일은 `build/reports/verification/<실행 ID>` 아래에 생긴다. `run.txt`에 커밋과 실행 설정을 기록한다.

| 결과 파일 | 합격 조건 |
| --- | --- |
| `soak.json` | `pass`가 `true`다. `errors`, `violations`, `stale`이 비어 있거나 0이다. `integrity`가 `ok`다. `published`가 `acked`와 `deadLettered`의 합과 같다. 두 큐의 최종 개수가 모두 0이다. `resourceSamples`에서 열린 파일 수, 스레드 수, heap, RSS가 수집 뒤 감소하지 않고 계속 증가하지 않는다. |
| `benchmark-1.json`부터 `benchmark-3.json`까지 | `errors`가 0이다. 같은 호스트에서 세 번의 중앙값과 범위를 비교한다. 공유 CI 러너의 절대값으로 릴리스 여부를 정하지 않는다. |
| SIGKILL 검사 | `SqliteSigkillTest`가 5회 모두 통과한다. |
| 배포 아티팩트 검사 | classpath 소비자와 module-path 소비자가 `CONSUMED hello`를 출력한다. `published-artifact.txt`에 실제로 읽은 JAR의 SHA-256을 기록한다. |

### 전원 장애 검사

프로세스 강제 종료 검사는 전원 장애를 대신하지 않는다. LazyFS 같은 파일시스템 장애 주입기나 블록 장치 캐시를 버릴 수 있는 Linux VM에서 `POWER_LOSS` 시나리오를 실행한다. 저장소 환경에는 LazyFS가 없다.

전원 장애 검사는 아래 조건을 만족해야 한다.

1. 성공 응답을 받은 `POWER_LOSS` 발행과 정산이 주입한 전원 장애 뒤에도 남는다.
2. `PRAGMA integrity_check`가 `ok`를 반환한다.
3. 큐가 문서에 적은 상태를 유지한다.

호스트, 파일시스템, 실행 명령, 결과 파일을 릴리스 증거에 남긴다.

### soak

`SoakMain`은 고유 메시지를 발행한다. 소비자는 ACK, NACK, REJECT로 정산한다. 거부한 메시지와 최대 전달 횟수를 다 쓴 메시지는 dead letter 큐로 옮긴다. 실행 중에 스냅샷을 만들고, 데이터베이스를 다시 열어 무결성을 검증한다.

릴리스 기준 실행 시간은 24시간이다. 시간이 있으면 72시간으로 늘린다. 불변식이 깨지거나, GC 뒤에 열린 파일, 스레드, RSS, heap이 내려오지 않으면 원인을 고친다.

### benchmark

`BenchmarkMain`은 네 조합을 측정한다. 인메모리, SQLite `PROCESS_CRASH`의 chunk 1과 chunk 100, SQLite `POWER_LOSS`의 chunk 100이다. 각 조합은 1초 동안 예열한 뒤 `BENCHMARK_SECONDS` 동안 측정한다. 결과 파일에는 JDK, 운영체제, CPU 수, 파일시스템 종류가 들어간다.

조용한 머신에서 세 번 실행한다. 같은 머신의 실행 간 범위보다 큰 회귀가 있으면 릴리스를 멈춘다. 한 번 실행한 결과는 기준선이 아니다.

### 배포 아티팩트

배포 아티팩트 검사는 로컬 Maven 저장소에 배포한 JAR을 임시 Maven 저장소에서 가져온다. classpath 소비자와 module-path 소비자가 그 JAR로 메시지를 발행하고 소비한다. 스크립트는 실제로 읽은 JAR의 SHA-256을 출력한다.

```sh
docs/verification/check-published-artifact.sh
```

이미 올린 RC를 검사하려면 `SMQ_CONSUMER_REPO`와 `SMQ_CONSUMER_VERSION`을 지정한다. 상대 파일 경로는 저장소 루트 기준으로 해석한다. `SMQ_CONSUMER_REPO`에는 RC 아티팩트가 있는 저장소만 지정한다.

## 공개 전 검증

Maven Central Portal에서 Publish를 누르기 전에 아래 항목을 검증한다.

1. 릴리스 커밋의 Linux CI, Windows CI, 일일 변이 테스트가 통과했다.
2. `0.1.0` 릴리스 PR이 `api-break-approved` 변경을 기록했다.
3. RC 아티팩트가 Linux와 Windows의 배포 아티팩트 검사를 통과했다.
4. soak 결과가 24시간 이상이고 리소스 누수가 없다.
5. benchmark 결과가 세 번 있고 기준선을 검토했다.
6. 릴리스 노트에 지원 범위, 알려진 제한, 업그레이드 안내가 있다.
7. SBOM과 아티팩트 체크섬을 릴리스 증거에 보관했다. `published-artifact.txt`의 SHA-256이 Portal에 올린 후보의 JAR 체크섬과 같다.

공개 뒤 커밋에 태그를 만들고 GitHub Release를 만든다. 릴리스 노트에 증거 파일 경로를 적는다.
