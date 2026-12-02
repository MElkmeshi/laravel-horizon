//! `RedisTagRepository`: the monitored tags and the jobs under each tag.

use indexmap::IndexMap;

use crate::store::{Store, microtime};

/// `RedisTagRepository`, over Horizon's Redis connection.
#[derive(Debug, Clone)]
pub struct TagRepository {
    store: Store,
}

impl TagRepository {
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

    pub(crate) const fn with(store: Store) -> Self {
        Self { store }
    }

    /// The monitored tags: `monitoring()`.
    ///
    /// # Errors
    ///
    /// Fails when Redis does.
    pub async fn monitoring(&self) -> laravel::Result<Vec<String>> {
        self.store.command("SMEMBERS", "monitoring").await
    }

    /// Those of `tags` that are monitored: `monitored()`.
    ///
    /// # Errors
    ///
    /// Fails when Redis does.
    pub async fn monitored(&self, tags: &[String]) -> laravel::Result<Vec<String>> {
        if tags.is_empty() {
            return Ok(Vec::new());
        }
        let monitoring = self.monitoring().await?;
        Ok(tags.iter().filter(|tag| monitoring.contains(tag)).cloned().collect())
    }

    /// Starts monitoring `tag`: `monitor()`.
    ///
    /// # Errors
    ///
    /// Fails when Redis does.
    pub async fn monitor(&self, tag: &str) -> laravel::Result<()> {
        let _: u64 = self.store.command("SADD", "monitoring").arg(tag).await?;
        Ok(())
    }

    /// Stops monitoring `tag`: `stopMonitoring()`.
    ///
    /// # Errors
    ///
    /// Fails when Redis does.
    pub async fn stop_monitoring(&self, tag: &str) -> laravel::Result<()> {
        let _: u64 = self.store.command("SREM", "monitoring").arg(tag).await?;
        Ok(())
    }

    /// Adds the job `id` under each of `tags`: `add()`.
    ///
    /// # Errors
    ///
    /// Fails when Redis does.
    pub async fn add(&self, id: &str, tags: &[String]) -> laravel::Result<()> {
        self.add_with_expiry(None, id, tags).await
    }

    /// Adds the job `id` under each of `tags`, which expire after `minutes`: `addTemporary()`.
    ///
    /// # Errors
    ///
    /// Fails when Redis does.
    pub async fn add_temporary(&self, minutes: u64, id: &str, tags: &[String]) -> laravel::Result<()> {
        self.add_with_expiry(Some(minutes), id, tags).await
    }

    async fn add_with_expiry(&self, minutes: Option<u64>, id: &str, tags: &[String]) -> laravel::Result<()> {
        if tags.is_empty() {
            return Ok(());
        }
        let score = microtime();
        let () = self
            .store
            .pipeline(|pipe| {
                for tag in tags {
                    pipe.cmd("ZADD", tag).arg(score).arg(id).ignore();
                    if let Some(minutes) = minutes {
                        pipe.cmd("EXPIRE", tag).arg(minutes.saturating_mul(60)).ignore();
                    }
                }
            })
            .await?;
        Ok(())
    }

    /// The number of jobs under `tag`: `count()`.
    ///
    /// # Errors
    ///
    /// Fails when Redis does.
    pub async fn count(&self, tag: &str) -> laravel::Result<u64> {
        self.store.command("ZCARD", tag).await
    }

    /// The IDs of the jobs under `tag`: `jobs()`.
    ///
    /// # Errors
    ///
    /// Fails when Redis does.
    pub async fn jobs(&self, tag: &str) -> laravel::Result<Vec<String>> {
        self.store.command("ZRANGE", tag).arg(0).arg(-1).await
    }

    /// `limit` job IDs under `tag`, newest first, from `starting_at`, keyed by position:
    /// `paginate()`.
    ///
    /// # Errors
    ///
    /// Fails when Redis does.
    pub async fn paginate(&self, tag: &str, starting_at: i64, limit: i64) -> laravel::Result<IndexMap<i64, String>> {
        let ids: Vec<String> = self
            .store
            .command("ZREVRANGE", tag)
            .arg(starting_at)
            .arg(starting_at + limit - 1)
            .await?;
        Ok((starting_at..).zip(ids).collect())
    }

    /// Removes the jobs `ids` from `tags`: `forgetJobs()`.
    ///
    /// # Errors
    ///
    /// Fails when Redis does.
    pub async fn forget_jobs(&self, tags: &[String], ids: &[String]) -> laravel::Result<()> {
        if tags.is_empty() || ids.is_empty() {
            return Ok(());
        }
        let () = self
            .store
            .pipeline(|pipe| {
                for tag in tags {
                    for id in ids {
                        pipe.cmd("ZREM", tag).arg(id).ignore();
                    }
                }
            })
            .await?;
        Ok(())
    }

    /// Deletes `tag`: `forget()`.
    ///
    /// # Errors
    ///
    /// Fails when Redis does.
    pub async fn forget(&self, tag: &str) -> laravel::Result<()> {
        let _: u64 = self.store.command("DEL", tag).await?;
        Ok(())
    }
}
