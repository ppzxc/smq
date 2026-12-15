---
status: accepted
date: 2026-12-02
decision-makers: ppzxc
---

# Windows에는 절대 처리량 하한을 두지 않는다

## Context and Problem Statement
Windows 로컬 NTFS 처리량은 Linux보다 낮고 편차가 크다. smq 없이 sqlite-jdbc만으로도 fsync·일반 쓰기 격차가 재현됐고, 안티바이러스 필터의 기여도는 확인하지 못했다.

[ADR-0006](0006-windows-support-is-conditional-on-verification.md)이 미룬 하한을 정한다. Linux 하한은 특정 하드웨어 성질을 전제하므로 다른 Windows 장비에 적용할 수 없다.

## Considered Options
* Windows 절대 하한 없음, 결과 기록만 유지
* Linux 하한을 Windows에도 적용
* Windows 전용 절대 하한 설정
* 사용자가 하한을 설정

## Decision Outcome

We chose option "Windows 절대 하한 없음, 결과 기록만 유지", because I/O 비용이 장비·OS·안티바이러스 구성에 따라 달라 한 장비의 수치를 다른 Windows 장비의 합격 기준으로 쓸 수 없기 때문이다.

### Consequences

* Good, because 특정 장비의 느린 fsync가 Windows 지원과 릴리스 판정을 막지 않는다.
* Bad, because Windows 성능 회귀를 자동으로 막지 못하고 수동 측정과 기록에 의존한다.

### Confirmation

`.github/workflows/ci-windows.yml`은 `./gradlew check`만 실행하며 절대 처리량 하한을 검사하지 않는다. 현재 벤치마크 하네스와 Linux 릴리스 게이트도 없으므로 처리량 판정은 자동화되어 있지 않다.

## More Information

Windows 수치는 회차 편차가 커서 정밀하게 비교하지 않는다. 성능이 중요하면 `PROCESS_CRASH`나 큰 배치를 권하며, 안티바이러스 제외 경로의 효과는 검증되지 않았다.
