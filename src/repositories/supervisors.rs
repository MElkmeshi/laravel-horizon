//! `RedisMasterSupervisorRepository` and `RedisSupervisorRepository`: the running master
//! supervisors and supervisors, as each one reports itself every second.

use indexmap::IndexMap;
use serde::Serialize;
use serde_json::Value;

use crate::store::{Store, now};

/// A running master supervisor, as stored.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct MasterRecord {
    /// `{hostname}-{token}`.
    pub name: String,
    /// The environment it deployed.
    pub environment: Option<String>,
    /// Its process ID.
    pub pid: String,
    /// `running` or `paused`.
    pub status: String,
    /// The names of its supervisors.
    pub supervisors: Vec<String>,
}

/// A running supervisor, as stored.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct SupervisorRecord {
    /// `{master}:{supervisor}`.
    pub name: String,
    /// The master supervisor's name.
    pub master: String,
    /// The process ID.
    pub pid: String,
    /// `running` or `paused`.
    pub status: String,
    /// The number of worker processes per `connection:queue`.
    pub processes: IndexMap<String, u64>,
    /// The supervisor's options, as `SupervisorOptions::toArray()` gives them.
    pub options: Value,
}

/// `RedisMasterSupervisorRepository`, over Horizon's Redis connection.
#[derive(Debug, Clone)]
pub struct MasterSupervisorRepository {
    store: Store,
}

impl MasterSupervisorRepository {
    /// The repository of the current application.
    ///
    /// # Errors
    ///
    /// Fails when Horizon's Redis connection isn't configured.
    pub fn current() -> laravel::Result<Self> {
        Ok(Self {
            store: Store::current()?,
        })
    }

    /// The names of the masters that reported in the last 14 seconds: `names()`.
    ///
    /// # Errors
    ///
    /// Fails when Redis does.
    pub async fn names(&self) -> laravel::Result<Vec<String>> {
        self.store
            .command("ZREVRANGEBYSCORE", "masters")
            .arg("+inf")
            .arg(now() - 14)
            .await
    }

    /// Every running master: `all()`.
    ///
    /// # Errors
    ///
    /// Fails when Redis does.
    pub async fn all(&self) -> laravel::Result<Vec<MasterRecord>> {
        let names = self.names().await?;
        self.get(&names).await
    }

    /// The master `name`: `find()`.
    ///
    /// # Errors
    ///
    /// Fails when Redis does.
    pub async fn find(&self, name: &str) -> laravel::Result<Option<MasterRecord>> {
        Ok(self.get(&[name.to_owned()]).await?.into_iter().next())
    }

    /// The masters `names`, skipping those that expired: `get()`.
    ///
    /// # Errors
    ///
    /// Fails when Redis does.
    pub async fn get(&self, names: &[String]) -> laravel::Result<Vec<MasterRecord>> {
        if names.is_empty() {
            return Ok(Vec::new());
        }
        let rows: Vec<Vec<Option<String>>> = self
            .store
            .pipeline(|pipe| {
                for name in names {
                    pipe.cmd("HMGET", &format!("master:{name}"))
                        .arg(&["name", "pid", "status", "supervisors", "environment"][..]);
                }
            })
            .await?;
        Ok(rows
            .into_iter()
            .filter_map(|row| {
                let mut row = row.into_iter();
                let name = row.next().flatten().filter(|name| !name.is_empty())?;
                let pid = row.next().flatten().unwrap_or_default();
                let status = row.next().flatten().unwrap_or_default();
                let supervisors = row
                    .next()
                    .flatten()
                    .and_then(|supervisors| serde_json::from_str(&supervisors).ok())
                    .unwrap_or_default();
                let environment = row.next().flatten();
                Some(MasterRecord {
                    name,
                    environment,
                    pid,
                    status,
                    supervisors,
                })
            })
            .collect())
    }

    /// Stores a master's state, which expires in 15 seconds: `update()`.
    ///
    /// # Errors
    ///
    /// Fails when Redis does.
    pub async fn update(&self, master: &MasterRecord) -> laravel::Result<()> {
        let key = format!("master:{}", master.name);
        let supervisors = serde_json::to_string(&master.supervisors).unwrap_or_else(|_| "[]".to_owned());
        let () = self
            .store
            .pipeline(|pipe| {
                pipe.cmd("HSET", &key)
                    .arg(("name", &master.name))
                    .arg(("environment", master.environment.as_deref().unwrap_or_default()))
                    .arg(("pid", &master.pid))
                    .arg(("status", &master.status))
                    .arg(("supervisors", &supervisors))
                    .ignore();
                pipe.cmd("ZADD", "masters").arg(now()).arg(&master.name).ignore();
                pipe.cmd("EXPIRE", &key).arg(15).ignore();
            })
            .await?;
        Ok(())
    }

    /// Deletes the master `name` and its supervisors: `forget()`.
    ///
    /// # Errors
    ///
    /// Fails when Redis does.
    pub async fn forget(&self, name: &str) -> laravel::Result<()> {
        let Some(master) = self.find(name).await? else {
            return Ok(());
        };
        SupervisorRepository {
            store: self.store.clone(),
        }
        .forget(&master.supervisors)
        .await?;
        let _: u64 = self.store.command("DEL", &format!("master:{name}")).await?;
        let _: u64 = self.store.command("ZREM", "masters").arg(name).await?;
        Ok(())
    }

    /// Removes the masters that stopped reporting: `flushExpired()`.
    ///
    /// # Errors
    ///
    /// Fails when Redis does.
    pub async fn flush_expired(&self) -> laravel::Result<()> {
        let _: u64 = self
            .store
            .command("ZREMRANGEBYSCORE", "masters")
            .arg("-inf")
            .arg(now() - 14)
            .await?;
        Ok(())
    }
}

/// `RedisSupervisorRepository`, over Horizon's Redis connection.
#[derive(Debug, Clone)]
pub struct SupervisorRepository {
    store: Store,
}

impl SupervisorRepository {
    /// The repository of the current application.
    ///
    /// # Errors
    ///
    /// Fails when Horizon's Redis connection isn't configured.
    pub fn current() -> laravel::Result<Self> {
        Ok(Self {
            store: Store::current()?,
        })
    }

    /// The names of the supervisors that reported in the last 29 seconds: `names()`.
    ///
    /// # Errors
    ///
    /// Fails when Redis does.
    pub async fn names(&self) -> laravel::Result<Vec<String>> {
        self.store
            .command("ZREVRANGEBYSCORE", "supervisors")
            .arg("+inf")
            .arg(now() - 29)
            .await
    }

    /// Every running supervisor: `all()`.
    ///
    /// # Errors
    ///
    /// Fails when Redis does.
    pub async fn all(&self) -> laravel::Result<Vec<SupervisorRecord>> {
        let names = self.names().await?;
        self.get(&names).await
    }

    /// The supervisor `name`: `find()`.
    ///
    /// # Errors
    ///
    /// Fails when Redis does.
    pub async fn find(&self, name: &str) -> laravel::Result<Option<SupervisorRecord>> {
        Ok(self.get(&[name.to_owned()]).await?.into_iter().next())
    }

    /// The supervisors `names`, skipping those that expired: `get()`.
    ///
    /// # Errors
    ///
    /// Fails when Redis does.
    pub async fn get(&self, names: &[String]) -> laravel::Result<Vec<SupervisorRecord>> {
        if names.is_empty() {
            return Ok(Vec::new());
        }
        let rows: Vec<Vec<Option<String>>> = self
            .store
            .pipeline(|pipe| {
                for name in names {
                    pipe.cmd("HMGET", &format!("supervisor:{name}"))
                        .arg(&["name", "master", "pid", "status", "processes", "options"][..]);
                }
            })
            .await?;
        Ok(rows
            .into_iter()
            .filter_map(|row| {
                let mut row = row.into_iter();
                let name = row.next().flatten().filter(|name| !name.is_empty())?;
                let master = row.next().flatten().unwrap_or_default();
                let pid = row.next().flatten().unwrap_or_default();
                let status = row.next().flatten().unwrap_or_default();
                let processes = row
                    .next()
                    .flatten()
                    .and_then(|processes| serde_json::from_str(&processes).ok())
                    .unwrap_or_default();
                let options = row
                    .next()
                    .flatten()
                    .and_then(|options| serde_json::from_str(&options).ok())
                    .unwrap_or(Value::Null);
                Some(SupervisorRecord {
                    name,
                    master,
                    pid,
                    status,
                    processes,
                    options,
                })
            })
            .collect())
    }

    /// The longest `timeout` of the running supervisors: `longestActiveTimeout()`.
    ///
    /// # Errors
    ///
    /// Fails when Redis does.
    pub async fn longest_active_timeout(&self) -> laravel::Result<u64> {
        Ok(self
            .all()
            .await?
            .iter()
            .filter_map(|supervisor| supervisor.options.get("timeout").and_then(Value::as_u64))
            .max()
            .unwrap_or(0))
    }

    /// Stores a supervisor's state, which expires in 30 seconds: `update()`.
    ///
    /// # Errors
    ///
    /// Fails when Redis does.
    pub async fn update(&self, supervisor: &SupervisorRecord) -> laravel::Result<()> {
        let key = format!("supervisor:{}", supervisor.name);
        let processes = serde_json::to_string(&supervisor.processes).unwrap_or_else(|_| "{}".to_owned());
        let () = self
            .store
            .pipeline(|pipe| {
                pipe.cmd("HSET", &key)
                    .arg(("name", &supervisor.name))
                    .arg(("master", &supervisor.master))
                    .arg(("pid", &supervisor.pid))
                    .arg(("status", &supervisor.status))
                    .arg(("processes", &processes))
                    .arg(("options", supervisor.options.to_string()))
                    .ignore();
                pipe.cmd("ZADD", "supervisors")
                    .arg(now())
                    .arg(&supervisor.name)
                    .ignore();
                pipe.cmd("EXPIRE", &key).arg(30).ignore();
            })
            .await?;
        Ok(())
    }

    /// Deletes the supervisors `names`: `forget()`.
    ///
    /// # Errors
    ///
    /// Fails when Redis does.
    pub async fn forget(&self, names: &[String]) -> laravel::Result<()> {
        if names.is_empty() {
            return Ok(());
        }
        let keys: Vec<String> = names
            .iter()
            .map(|name| self.store.key(&format!("supervisor:{name}")))
            .collect();
        let _: u64 = self.store.connection.command("DEL").arg(&keys).await?;
        let _: u64 = self.store.command("ZREM", "supervisors").arg(names).await?;
        Ok(())
    }

    /// Removes the supervisors that stopped reporting: `flushExpired()`.
    ///
    /// # Errors
    ///
    /// Fails when Redis does.
    pub async fn flush_expired(&self) -> laravel::Result<()> {
        let _: u64 = self
            .store
            .command("ZREMRANGEBYSCORE", "supervisors")
            .arg("-inf")
            .arg(now() - 14)
            .await?;
        Ok(())
    }
}
