# 2026-12-09(수) [로컬 docker compose로 화면을 실행하려고] 프론트 이미지 추가
FROM node:22-alpine AS build
WORKDIR /app
COPY package.json package-lock.json ./
RUN npm ci
COPY . .
ARG VITE_API_BASE_URL=http://localhost:5080
ARG VITE_MAPS_LOCAL=false
ARG VITE_MAPS_AI_PROVIDER=azure
ARG VITE_MAPS_LOCAL_MAPPING=false
ENV VITE_API_BASE_URL=$VITE_API_BASE_URL
ENV VITE_MAPS_LOCAL=$VITE_MAPS_LOCAL
ENV VITE_MAPS_AI_PROVIDER=$VITE_MAPS_AI_PROVIDER
ENV VITE_MAPS_LOCAL_MAPPING=$VITE_MAPS_LOCAL_MAPPING
RUN npm run build:dev

FROM nginx:alpine
COPY nginx.conf /etc/nginx/conf.d/default.conf
COPY --from=build /app/dist /usr/share/nginx/html
