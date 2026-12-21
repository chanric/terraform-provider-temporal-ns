terraform {
  required_providers {
    temporalns = {
      source = "chanric/temporal-ns"
    }
  }
}

provider "temporalns" {
  endpoint  = "localhost:7233"
  namespace = "default"
}
