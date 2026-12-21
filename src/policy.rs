use anyhow::{Result, ensure};

#[derive(Clone, Debug)]
pub struct ScalingPolicy {
    pub min_units: u32,
    pub max_units: u32,
    pub target_cpu_millis_per_unit: f64,
}

impl ScalingPolicy {
    pub fn desired_units(&self, total_cpu_millis: f64) -> Result<u32> {
        ensure!(self.min_units > 0, "minimum units must be positive");
        ensure!(
            self.min_units <= self.max_units,
            "minimum units must not exceed maximum units"
        );
        ensure!(
            self.target_cpu_millis_per_unit.is_finite() && self.target_cpu_millis_per_unit > 0.0,
            "target CPU must be finite and positive"
        );
        ensure!(
            total_cpu_millis.is_finite() && total_cpu_millis >= 0.0,
            "total CPU must be finite and non-negative"
        );

        let desired = (total_cpu_millis / self.target_cpu_millis_per_unit).ceil() as u32;
        Ok(desired.clamp(self.min_units, self.max_units))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn policy() -> ScalingPolicy {
        ScalingPolicy {
            min_units: 2,
            max_units: 6,
            target_cpu_millis_per_unit: 700.0,
        }
    }

    #[test]
    fn preserves_the_existing_capacity_formula_and_bounds() {
        assert_eq!(policy().desired_units(0.0).unwrap(), 2);
        assert_eq!(policy().desired_units(700.0).unwrap(), 2);
        assert_eq!(policy().desired_units(1400.0).unwrap(), 2);
        assert_eq!(policy().desired_units(1400.1).unwrap(), 3);
        assert_eq!(policy().desired_units(2998.58).unwrap(), 5);
        assert_eq!(policy().desired_units(10_000.0).unwrap(), 6);
    }

    #[test]
    fn rejects_invalid_configuration_and_samples() {
        let invalid_bounds = ScalingPolicy {
            min_units: 7,
            ..policy()
        };
        let invalid_target = ScalingPolicy {
            target_cpu_millis_per_unit: 0.0,
            ..policy()
        };
        assert!(invalid_bounds.desired_units(1000.0).is_err());
        assert!(invalid_target.desired_units(1000.0).is_err());
        assert!(policy().desired_units(f64::NAN).is_err());
        assert!(policy().desired_units(-1.0).is_err());
    }
}
