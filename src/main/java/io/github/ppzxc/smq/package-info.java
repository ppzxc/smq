/**
 * 소형 메시지 큐의 공개 API.
 *
 * <p>SQLite에서 {@link Smq#snapshot(java.nio.file.Path)}이 데이터베이스를 복사하는 동안
 * 발행, 꺼내기, 처리 결과 반영, 리스 연장이 대기한다. 대기 시간은 데이터베이스 크기에 따라 늘어난다.
 * 대상 파일시스템에는 스냅샷 파일을 쓸 여유 공간이 필요하며, 호출 전에 여유 공간을 검사하지 않는다.
 */
@org.jspecify.annotations.NullMarked
package io.github.ppzxc.smq;
