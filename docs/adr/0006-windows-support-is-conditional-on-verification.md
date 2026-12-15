---
status: accepted
date: 2026-11-03
decision-makers: ppzxc
---

# Windows 지원은 검증을 통과한 범위에서만 선언한다

## Context and Problem Statement
Windows 로컬 NTFS 지원을 선언하려면 빌드, 잠금 정확성, 성능을 확인해야 한다. 당시 Windows는 처리량이 낮고 원인은 미확인이었다.

범위는 로컬 NTFS로 한정한다. SMB·네트워크 드라이브·동기화 폴더·ReFS와 WSL의 `/mnt/c` 경유 접근은 같은 호스트의 공유 메모리와 잠금을 신뢰할 수 없어 제외한다.

## Considered Options
* 검증 뒤 로컬 NTFS 지원 선언
* 지금 미지원으로 닫기
* 정확성·성능을 보증하지 않는 무보증 지원
* 검증 없이 정식 지원

## Decision Outcome

We chose option "검증 뒤 로컬 NTFS 지원 선언", because 지원은 되돌리기 어려운 약속이고 잠금 안전성은 성능이 아니라 정확성 문제이기 때문이다.

### Consequences

* Good, because 검증된 로컬 환경과 보장하기 어려운 네트워크 환경을 구분할 수 있다.
* Bad, because 지원 선언까지 빌드·잠금·성능 확인이 필요하고 장비별 처리량 편차는 남는다.

### Confirmation

`.github/workflows/ci-windows.yml`이 `windows-latest`에서 `./gradlew check`를 실행한다. `SqliteSingleProcessLockTest`와 `SqliteCrossProcessLockTest`가 중복·둘째 프로세스 열기의 거부를 확인한다. Windows 절대 처리량 하한은 CI에 없다.

## More Information

[ADR-0012](0012-single-jvm-only-enforced-by-lock-file-and-exclusive-mode.md)는 다중 프로세스 안전성 검증 조건을 "NTFS에서도 둘째 프로세스 열기 거부"로 바꿨다. 성능 하한은 [ADR-0008](0008-windows-has-no-absolute-throughput-floor.md)이 정한다.
