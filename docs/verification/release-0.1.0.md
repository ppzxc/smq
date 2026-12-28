# 0.1.0 릴리스 검증

0.1.0을 공개하기 전에 이 문서의 검사를 실행한다. PR마다 비용이 작은 검사를 돌린다. 릴리스 후보에서는 soak, benchmark, 배포 아티팩트 검사를 한 번 실행하고 결과 파일을 릴리스 이슈에 첨부한다.

## 지원 범위

릴리스 노트에 아래 조건을 적는다.

- JDK 25를 Linux 또는 Windows의 로컬 파일시스템에서 사용한다.
- JVM 하나가 SQLite 파일 하나를 연다. 두 번째 열기는 `StorageLockedException`으로 실패한다.
- 전달 보장은 at-least-once다. 핸들러는 멱등하게 만든다.
- 성공한 발행과 정산은 프로세스가 죽어도 남는다. 전원 또는 OS 장애가 나면 가장 최근 커밋을 잃을 수 있으며, smq는 이 경우를 보장하지 않는다.
- 0.0.1의 기본값은 fsync를 지키는 저장 장치에서 전원 장애까지 견뎠다. 0.1.0으로 올리면 보장이 프로세스 크래시까지로 약해지고, 이를 되돌리는 옵션은 없다. 빌더의 `durability(...)` 호출은 지운다. [ADR 0027](../adr/0027-durability-is-fixed-to-process-crash.md)
- `maxDeliveries` 기본값은 무제한이다. 최대 전달 횟수를 정하면 dead letter 큐도 정해야 한다.
- `counts()`는 기록한 상태 전환을 따라 센 근사값이다.
- 인메모리 저장소는 스냅샷을 지원하지 않는다.

## PR 검사

PR마다 아래 명령을 실행한다.

```sh
./gradlew check
```

Linux CI는 변경 직전의 `main`을 기준으로, 릴리스 워크플로는 최신 GitHub Release를 기준으로 `apiCompatibility`를 실행한다. 공개 API를 깨뜨리는 변경에는 [ADR 0023](../adr/0023-public-api-breaking-changes-require-approval.md)의 `api-break-approved` 라벨이 필요하다. Windows CI는 로컬 NTFS에서 `./gradlew check`와 배포 아티팩트 검사를 실행한다.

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
| `benchmark-1.json`부터 `benchmark-3.json`까지 | `pass`가 `true`다. `errors`가 0이다. 같은 호스트에서 세 번의 중앙값과 범위를 비교한다. 공유 CI 러너의 절대값으로 릴리스 여부를 정하지 않는다. |
| SIGKILL 검사 | `SqliteSigkillTest`가 5회 모두 통과한다. |
| 배포 아티팩트 검사 | classpath 소비자와 module-path 소비자가 `CONSUMED hello`를 출력한다. `published-artifact.txt`에 실제로 읽은 JAR의 SHA-256을 기록한다. |

### 전원 장애

전원 장애와 OS 장애는 지원 범위 밖이므로 릴리스 검사에 넣지 않는다. SIGKILL 검사는 프로세스 크래시만 확인하며 전원 장애의 증거가 아니다.

### soak

`SoakMain`은 고유 메시지를 발행한다. 소비자는 ACK, NACK, REJECT로 정산한다. 거부한 메시지와 최대 전달 횟수를 다 쓴 메시지는 dead letter 큐로 옮긴다. 실행 중에 스냅샷을 만들고, 데이터베이스를 다시 열어 무결성을 검증한다.

릴리스 기준 실행 시간은 24시간이다. 시간이 있으면 72시간으로 늘린다. 불변식이 깨지거나, GC 뒤에 열린 파일, 스레드, RSS, heap이 내려오지 않으면 원인을 고친다.

### benchmark

`BenchmarkMain`은 스레드 하나로 세 조합을 측정한다. 인메모리의 chunk 1, SQLite의 chunk 1과 chunk 100이다. 이어서 여러 스레드가 SQLite 큐 하나를 함께 쓰는 여섯 조합을 측정한다. 각 조합은 1초 동안 예열한 뒤 `BENCHMARK_SECONDS` 동안 측정한다. 결과 파일에는 JDK, 운영체제, CPU 수, 파일시스템 종류가 들어간다.

동시 조합의 페이로드는 512바이트다.

| 이름 | 프로듀서 스레드 | 발행 배치 크기 | 시작할 때 쌓인 메시지 | 소비 방법 |
| --- | --- | --- | --- | --- |
| `sqlite-concurrent-single` | 64 | 1 | 0 | `pull` |
| `sqlite-concurrent-batch` | 8 | 100 | 0 | `pull` |
| `sqlite-concurrent-many-batches` | 64 | 100 | 0 | `pull` |
| `sqlite-concurrent-backlog` | 8 | 100 | 100,000 | `pull` |
| `sqlite-concurrent-listen` | 64 | 1 | 0 | `listen` |
| `sqlite-concurrent-listen-async` | 64 | 1 | 0 | `listenAsync` |

- `pull`: 컨슈머 스레드 4개가 최대 500개씩 꺼내 청크 전체를 ACK한다.
- `listen`: 동시 처리 수는 256이다. 핸들러는 바로 반환한다.
- `listenAsync`: 동시 처리 수는 1,000이다. 핸들러가 돌려준 `CompletionStage`는 스레드 하나가 20ms 뒤에 완료한다.

IN(`inPerSecond`)은 측정 구간에 발행한 메시지 수를, OUT(`outPerSecond`)은 같은 구간에 `OK`로 정산한 메시지 수를 초당 값으로 나타낸다. 측정 구간이 끝나면 발행을 멈추고 최대 10초 동안 큐를 비운다. 아래 조건 중 하나라도 어기면 그 조합은 실패하고 프로세스는 1로 끝난다. 이유는 `failures`에 남는다.

- 측정 구간에 발행한 메시지가 있다.
- OUT이 IN의 80% 이상이다.
- 오류가 없다.
- `STALE` 결과가 없다.
- 큐를 비운 뒤 `published`와 `acked`가 같다.

조용한 머신에서 세 번 실행한다. 같은 머신의 실행 간 범위보다 큰 회귀가 있으면 릴리스를 멈춘다. 한 번 실행한 결과는 기준선이 아니다.

### 배포 아티팩트

배포 아티팩트 검사는 로컬 Maven 저장소에 배포한 JAR을 임시 Maven 저장소에서 가져온다. classpath 소비자와 module-path 소비자가 그 JAR로 메시지를 발행하고 소비한다. 스크립트는 실제로 읽은 JAR의 SHA-256을 출력한다.

```sh
docs/verification/check-published-artifact.sh
```

이미 올린 RC를 검사하려면 `SMQ_CONSUMER_REPO`와 `SMQ_CONSUMER_VERSION`을 지정한다. 상대 파일 경로는 저장소 루트 기준으로 해석한다. `SMQ_CONSUMER_REPO`에는 RC 아티팩트가 있는 저장소만 지정한다.

### Portal 후보

Portal에 올린 JAR의 manifest에는 `Smq-Release-*` 값이 들어간다. 그래서 `check-release.sh`가 검사한 로컬 JAR과 SHA-256이 다르다. 업로드가 끝나고 배포가 `VALIDATED`가 되면 후보를 내려받아 다시 검사한다.

`CENTRAL_USERNAME`과 `CENTRAL_PASSWORD`에 Portal 사용자 토큰을 넣고 저장소 루트에서 실행한다.

```sh
version=0.1.0
directory="io/github/ppzxc/smq/$version"
token=$(printf '%s:%s' "$CENTRAL_USERNAME" "$CENTRAL_PASSWORD" | base64 | tr -d '\n')
rm -rf build/candidate
for extension in pom module jar; do
  curl -fsSL --create-dirs -o "build/candidate/$directory/smq-$version.$extension" \
    -H "Authorization: Bearer $token" \
    "https://central.sonatype.com/api/v1/publisher/deployments/download/$directory/smq-$version.$extension"
done
SMQ_CONSUMER_REPO=build/candidate \
SMQ_CONSUMER_VERSION="$version" \
SMQ_ARTIFACT_REPORT=build/candidate/published-artifact.txt \
docs/verification/check-published-artifact.sh
sha256sum "build/candidate/$directory/smq-$version.jar"
```

이전 후보가 남아 있으면 내려받기가 실패해도 옛 JAR로 검사가 통과한다. 그래서 `build/candidate`를 먼저 지운다.

Windows에서는 Git Bash를 쓴다. 먼저 `export TMPDIR=$(cygpath -m /tmp)`를 실행하고, 위 명령의 `SMQ_CONSUMER_REPO`를 `"file:///$(pwd -W)/build/candidate"`로 바꾼다.

## 공개 전 검증

Maven Central Portal에서 Publish를 누르기 전에 아래 항목을 검증한다.

1. 릴리스 커밋의 Linux CI, Windows CI, 일일 변이 테스트가 통과했다.
2. `0.1.0` 릴리스 PR이 `api-break-approved` 변경을 기록했다.
3. 내려받은 Portal 후보가 Linux와 Windows의 배포 아티팩트 검사를 통과했다.
4. soak 결과가 24시간 이상이고 리소스 누수가 없다.
5. benchmark 결과가 세 번 있고 기준선을 검토했다.
6. 릴리스 노트에 지원 범위, 알려진 제한, 업그레이드 안내가 있다.
7. SBOM과 아티팩트 체크섬을 릴리스 증거에 보관했다. Portal 후보를 검사한 `published-artifact.txt`의 SHA-256이 후보 JAR의 체크섬과 같다.

공개 뒤 커밋에 태그를 만들고 GitHub Release를 만든다. 릴리스 노트에 증거 파일 경로를 적는다.
