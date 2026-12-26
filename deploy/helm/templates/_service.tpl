{{/*
Generate a Deployment + Service for a Blinkut service.
Usage:
  {{- include "blinkut.service" (dict "service" . "name" "inventory" "imageRepo" .Values.global.image.repository "imageTag" .Values.global.image.tag) }}
*/}}
{{- define "blinkut.service" -}}
{{- $svc := .service -}}
{{- $name := .name -}}
{{- $fullname := printf "%s-%s" (include "blinkut.fullname" $svc) $name -}}
{{- $dbUrl := include "blinkut.dbUrl" $svc -}}
{{- $redisUrl := include "blinkut.redisUrl" $svc -}}
{{- $img := .Values.images.$name -}}
{{- $image := printf "%s:%s" $img.repository $img.tag -}}
{{- $port := 8000 -}}

apiVersion: apps/v1
kind: Deployment
metadata:
  name: {{ $fullname }}
  labels:
    {{- include "blinkut.labels" $svc }}
    app: {{ $name }}
spec:
  replicas: {{ .Values.global.replicaCount }}
  selector:
    matchLabels:
      app: {{ $name }}
      {{ include "blinkut.selectorLabels" $svc }}
  template:
    metadata:
      labels:
        app: {{ $name }}
        {{ include "blinkut.selectorLabels" $svc }}
    spec:
      containers:
        - name: {{ $name }}
          image: {{ $image }}
          imagePullPolicy: {{ .Values.imagePullPolicy }}
          env:
            - name: PYTHONPATH
              value: /app:/app/services
            - name: SERVICE_NAME
              value: {{ $name }}
            - name: DATABASE_URL
              value: {{ $dbUrl }}
            - name: REDIS_URL
              value: {{ $redisUrl }}
            {{- range $key, $val := .Values.services.$name.env }}
            - name: {{ $key }}
              value: {{ $val | quote }}
            {{- end }}
          ports:
            - containerPort: {{ $port }}
          {{- if .Values.global.resources }}
          resources:
            {{- toYaml .Values.global.resources | nindent 12 }}
          {{- end }}
          livenessProbe:
            httpGet:
              path: /health
              port: {{ $port }}
            initialDelaySeconds: 10
            periodSeconds: 10
          readinessProbe:
            httpGet:
              path: /health
              port: {{ $port }}
            initialDelaySeconds: 5
            periodSeconds: 5
---
apiVersion: v1
kind: Service
metadata:
  name: {{ $fullname }}
  labels:
    {{- include "blinkut.labels" $svc }}
    app: {{ $name }}
spec:
  type: ClusterIP
  ports:
    - port: 8000
      targetPort: {{ $port }}
  selector:
    app: {{ $name }}
{{- end }}
