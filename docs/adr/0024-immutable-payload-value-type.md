---
status: accepted
date: 2026-12-15
decision-makers: ppzxc
---

# payload 레코드 컴포넌트 대신 불변 Payload 값 타입을 쓴다

## Context and Problem Statement

`Message`와 `OutgoingMessage`는 `byte[]` payload 레코드 컴포넌트를 가져 배열 참조의 불변성을 지킬 수 없어 생성자와 접근자에서 복사하고 `ArrayRecordComponent` 정책 예외를 두 번 승인했다(ADR-0020). 또 발행 전 메시지를 `NewMessage`가 따로 소유해 같은 payload·헤더·지연 계약을 중복으로 구현했다.

## Considered Options

* `byte[]` 레코드 컴포넌트와 정책 예외 유지
* 불변 `Payload` 값 타입으로 교체

## Decision Outcome

We chose option "불변 `Payload` 값 타입으로 교체", because 배열 복사를 타입 안에 캡슐화해 정책 예외 없이 불변성을 지키고 중복된 발행 전 타입을 없애기 위해서다.

`Payload`는 레코드가 아닌 `final` 클래스로 바이트 배열을 생성자와 `toByteArray()`에서 복사하고, `size()`와 내용 기반 `equals`·`hashCode`, 크기만 보여 주는 `toString()`을 제공한다. `Message`와 `OutgoingMessage`는 `Payload` 컴포넌트를 가지며 두 타입에 대한 `ArrayRecordComponent` 예외를 `config/policy/policy-exceptions.xml`에서 제거했다. `Storage.publish`는 `List<OutgoingMessage>`를 받고 `NewMessage`는 삭제한다. 지연은 `OutgoingMessage`가 소유하므로 `NewMessage`의 `availableAt` 계산은 저장소가 발행 시점에 같은 의미로 수행한다.

### Consequences

* Good, because 정책 예외 두 항목이 사라지고 payload 불변성이 생성자·접근자 복사가 아니라 타입 계약이 된다. 발행 전 변환 계층이 사라져 발행 경로가 단순해진다.
* Bad, because 공개 API에서 `Message.payload()`와 `OutgoingMessage` 생성자·`Storage.publish` 시그니처가 바뀌어 소스·바이너리 호환성이 깨진다. `byte[]`가 필요할 때마다 `toByteArray()`로 복사해야 한다.

### Confirmation

`PayloadTest`·`OutgoingMessagePropertiesTest`·`MessageTest`가 입력·출력 복사, 내용 비교, 크기만 노출하는 문자열을 확인한다. `verifyPolicyExceptions`가 소스 억제와 레지스트리 항목이 서로 맞는지 검사하고, 두 예외가 제거된 뒤에도 통과한다.
