use serde::Deserialize;

#[derive(Debug, Clone, Deserialize)]
pub struct Identity {
    pub ground_station_id: String,
    pub vehicle_id: String,
    pub flight_id: String,
}

impl Identity {
    pub fn validate(&self) -> Result<(), String> {
        for (name, value) in [
            ("ground_station_id", &self.ground_station_id),
            ("vehicle_id", &self.vehicle_id),
            ("flight_id", &self.flight_id),
        ] {
            if value.trim().is_empty() {
                return Err(format!("identity.{name} must not be empty"));
            }
        }
        Ok(())
    }
}
