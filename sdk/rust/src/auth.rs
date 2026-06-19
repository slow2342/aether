use crate::pb;
use tonic::Request;

/// Client for authentication and authorization operations.
pub struct AuthClient<T = tonic::transport::Channel> {
    inner: pb::aether_auth_client::AetherAuthClient<T>,
}

impl<T> AuthClient<T>
where
    T: tonic::client::GrpcService<tonic::body::Body> + Clone,
    T::ResponseBody: tonic::codegen::Body<Data = tonic::codegen::Bytes> + Send + 'static,
    <T::ResponseBody as tonic::codegen::Body>::Error: Into<tonic::codegen::StdError> + Send,
{
    pub(crate) fn new(inner: T) -> Self {
        Self {
            inner: pb::aether_auth_client::AetherAuthClient::new(inner),
        }
    }

    /// Add a new user.
    pub async fn user_add(
        &self,
        name: impl Into<String>,
        password: impl Into<Vec<u8>>,
    ) -> crate::Result<pb::UserAddResponse> {
        let resp = self
            .inner
            .clone()
            .user_add(Request::new(pb::UserAddRequest {
                name: name.into(),
                password: password.into(),
            }))
            .await?;
        Ok(resp.into_inner())
    }

    /// Delete a user by name.
    pub async fn user_delete(
        &self,
        name: impl Into<String>,
    ) -> crate::Result<pb::UserDeleteResponse> {
        let resp = self
            .inner
            .clone()
            .user_delete(Request::new(pb::UserDeleteRequest { name: name.into() }))
            .await?;
        Ok(resp.into_inner())
    }

    /// Get user information.
    pub async fn user_get(&self, name: impl Into<String>) -> crate::Result<pb::UserGetResponse> {
        let resp = self
            .inner
            .clone()
            .user_get(Request::new(pb::UserGetRequest { name: name.into() }))
            .await?;
        Ok(resp.into_inner())
    }

    /// List all users.
    pub async fn user_list(&self) -> crate::Result<pb::UserListResponse> {
        let resp = self
            .inner
            .clone()
            .user_list(Request::new(pb::UserListRequest {}))
            .await?;
        Ok(resp.into_inner())
    }

    /// Change a user's password.
    pub async fn user_change_password(
        &self,
        name: impl Into<String>,
        password: impl Into<Vec<u8>>,
    ) -> crate::Result<pb::UserChangePasswordResponse> {
        let resp = self
            .inner
            .clone()
            .user_change_password(Request::new(pb::UserChangePasswordRequest {
                name: name.into(),
                password: password.into(),
            }))
            .await?;
        Ok(resp.into_inner())
    }

    /// Grant a role to a user.
    pub async fn user_grant_role(
        &self,
        user: impl Into<String>,
        role: impl Into<String>,
    ) -> crate::Result<pb::UserGrantRoleResponse> {
        let resp = self
            .inner
            .clone()
            .user_grant_role(Request::new(pb::UserGrantRoleRequest {
                user: user.into(),
                role: role.into(),
            }))
            .await?;
        Ok(resp.into_inner())
    }

    /// Revoke a role from a user.
    pub async fn user_revoke_role(
        &self,
        user: impl Into<String>,
        role: impl Into<String>,
    ) -> crate::Result<pb::UserRevokeRoleResponse> {
        let resp = self
            .inner
            .clone()
            .user_revoke_role(Request::new(pb::UserRevokeRoleRequest {
                user: user.into(),
                role: role.into(),
            }))
            .await?;
        Ok(resp.into_inner())
    }

    /// Add a new role.
    pub async fn role_add(&self, name: impl Into<String>) -> crate::Result<pb::RoleAddResponse> {
        let resp = self
            .inner
            .clone()
            .role_add(Request::new(pb::RoleAddRequest { name: name.into() }))
            .await?;
        Ok(resp.into_inner())
    }

    /// Delete a role by name.
    pub async fn role_delete(
        &self,
        name: impl Into<String>,
    ) -> crate::Result<pb::RoleDeleteResponse> {
        let resp = self
            .inner
            .clone()
            .role_delete(Request::new(pb::RoleDeleteRequest { name: name.into() }))
            .await?;
        Ok(resp.into_inner())
    }

    /// Get role information.
    pub async fn role_get(&self, name: impl Into<String>) -> crate::Result<pb::RoleGetResponse> {
        let resp = self
            .inner
            .clone()
            .role_get(Request::new(pb::RoleGetRequest { name: name.into() }))
            .await?;
        Ok(resp.into_inner())
    }

    /// List all roles.
    pub async fn role_list(&self) -> crate::Result<pb::RoleListResponse> {
        let resp = self
            .inner
            .clone()
            .role_list(Request::new(pb::RoleListRequest {}))
            .await?;
        Ok(resp.into_inner())
    }

    /// Grant a permission to a role.
    pub async fn role_grant_permission(
        &self,
        role: impl Into<String>,
        perm: pb::Permission,
    ) -> crate::Result<pb::RoleGrantPermissionResponse> {
        let resp = self
            .inner
            .clone()
            .role_grant_permission(Request::new(pb::RoleGrantPermissionRequest {
                role: role.into(),
                permission: Some(perm),
            }))
            .await?;
        Ok(resp.into_inner())
    }

    /// Revoke a permission from a role.
    pub async fn role_revoke_permission(
        &self,
        role: impl Into<String>,
        perm: pb::Permission,
    ) -> crate::Result<pb::RoleRevokePermissionResponse> {
        let resp = self
            .inner
            .clone()
            .role_revoke_permission(Request::new(pb::RoleRevokePermissionRequest {
                role: role.into(),
                permission: Some(perm),
            }))
            .await?;
        Ok(resp.into_inner())
    }

    /// Authenticate a user and obtain a token.
    pub async fn authenticate(
        &self,
        name: impl Into<String>,
        password: impl Into<Vec<u8>>,
    ) -> crate::Result<pb::AuthenticateResponse> {
        let resp = self
            .inner
            .clone()
            .authenticate(Request::new(pb::AuthenticateRequest {
                name: name.into(),
                password: password.into(),
            }))
            .await?;
        Ok(resp.into_inner())
    }

    /// Enable authentication. Requires setting a root password.
    pub async fn enable(
        &self,
        root_password: impl Into<Vec<u8>>,
    ) -> crate::Result<pb::AuthEnableResponse> {
        let resp = self
            .inner
            .clone()
            .auth_enable(Request::new(pb::AuthEnableRequest {
                root_password: root_password.into(),
            }))
            .await?;
        Ok(resp.into_inner())
    }

    /// Disable authentication.
    pub async fn disable(&self) -> crate::Result<pb::AuthDisableResponse> {
        let resp = self
            .inner
            .clone()
            .auth_disable(Request::new(pb::AuthDisableRequest {}))
            .await?;
        Ok(resp.into_inner())
    }

    /// Get authentication status.
    pub async fn status(&self) -> crate::Result<pb::AuthStatusResponse> {
        let resp = self
            .inner
            .clone()
            .auth_status(Request::new(pb::AuthStatusRequest {}))
            .await?;
        Ok(resp.into_inner())
    }
}
