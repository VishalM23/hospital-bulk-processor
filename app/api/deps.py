from fastapi import Request

from app.clients.hospital_api import HospitalDirectoryClient
from app.config import Settings
from app.services.csv_validator import CSVValidator
from app.services.orchestrator import BatchOrchestrator
from app.storage.base import BatchStore


def get_app_settings(request: Request) -> Settings:
    return request.app.state.settings


def get_batch_store(request: Request) -> BatchStore:
    return request.app.state.store


def get_hospital_client(request: Request) -> HospitalDirectoryClient:
    return request.app.state.hospital_client


def get_csv_validator(request: Request) -> CSVValidator:
    return request.app.state.csv_validator


def get_orchestrator(request: Request) -> BatchOrchestrator:
    return request.app.state.orchestrator
