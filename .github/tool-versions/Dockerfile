# CI 도구 버전의 단일 출처이다. 이미지는 빌드하지 않고 Dependabot의 docker 생태계가 태그를 갱신한다.
# 워크플로는 .github/scripts/tool-version.sh로 태그를 읽는다.
FROM aquasec/trivy:0.76.2 AS trivy
FROM golang:1.25.5 AS go
FROM zricethezav/gitleaks:v8.30.1 AS gitleaks
