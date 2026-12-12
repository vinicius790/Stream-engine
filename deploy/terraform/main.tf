terraform {
  required_version = ">= 1.5"
  required_providers {
    kubernetes = {
      source  = "hashicorp/kubernetes"
      version = "~> 2.30"
    }
    helm = {
      source  = "hashicorp/helm"
      version = "~> 2.12"
    }
  }
}

variable "kubeconfig_path" {
  type        = string
  default     = "~/.kube/config"
  description = "Caminho do kubeconfig do cluster de destino (qualquer nuvem ou local)."
}

variable "namespace" {
  type    = string
  default = "stream-engine"
}

variable "image_repository" {
  type    = string
  default = "stream-engine"
}

variable "image_tag" {
  type    = string
  default = "15.0.0"
}

variable "api_token" {
  type        = string
  sensitive   = true
  description = "Token Bearer da API REST (mín. 16 caracteres)."
  validation {
    condition     = length(var.api_token) >= 16
    error_message = "api_token deve ter ao menos 16 caracteres."
  }
}

provider "kubernetes" {
  config_path = var.kubeconfig_path
}

provider "helm" {
  kubernetes {
    config_path = var.kubeconfig_path
  }
}

resource "kubernetes_namespace" "this" {
  metadata {
    name = var.namespace
  }
}

resource "kubernetes_secret" "api_token" {
  metadata {
    name      = "stream-engine-token"
    namespace = kubernetes_namespace.this.metadata[0].name
  }
  data = {
    token = var.api_token
  }
}

resource "helm_release" "stream_engine" {
  name       = "stream-engine"
  chart      = "${path.module}/../helm/stream-engine"
  namespace  = kubernetes_namespace.this.metadata[0].name
  depends_on = [kubernetes_secret.api_token]

  set {
    name  = "image.repository"
    value = var.image_repository
  }
  set {
    name  = "image.tag"
    value = var.image_tag
  }
  set {
    name  = "auth.existingSecret"
    value = kubernetes_secret.api_token.metadata[0].name
  }
}
