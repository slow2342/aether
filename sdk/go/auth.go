package aether

import (
	"context"

	pb "github.com/aether-io/aether/sdk/go/aetherpb"
)

// AuthClient provides authentication and authorization operations.
type AuthClient struct {
	conn pb.AetherAuthClient
}

func (c *AuthClient) UserAdd(ctx context.Context, name string, password []byte) (*pb.UserAddResponse, error) {
	return c.conn.UserAdd(ctx, &pb.UserAddRequest{Name: name, Password: password})
}

func (c *AuthClient) UserDelete(ctx context.Context, name string) (*pb.UserDeleteResponse, error) {
	return c.conn.UserDelete(ctx, &pb.UserDeleteRequest{Name: name})
}

func (c *AuthClient) UserGet(ctx context.Context, name string) (*pb.UserGetResponse, error) {
	return c.conn.UserGet(ctx, &pb.UserGetRequest{Name: name})
}

func (c *AuthClient) UserList(ctx context.Context) (*pb.UserListResponse, error) {
	return c.conn.UserList(ctx, &pb.UserListRequest{})
}

func (c *AuthClient) UserChangePassword(ctx context.Context, name string, password []byte) (*pb.UserChangePasswordResponse, error) {
	return c.conn.UserChangePassword(ctx, &pb.UserChangePasswordRequest{Name: name, Password: password})
}

func (c *AuthClient) UserGrantRole(ctx context.Context, user, role string) (*pb.UserGrantRoleResponse, error) {
	return c.conn.UserGrantRole(ctx, &pb.UserGrantRoleRequest{User: user, Role: role})
}

func (c *AuthClient) UserRevokeRole(ctx context.Context, user, role string) (*pb.UserRevokeRoleResponse, error) {
	return c.conn.UserRevokeRole(ctx, &pb.UserRevokeRoleRequest{User: user, Role: role})
}

func (c *AuthClient) RoleAdd(ctx context.Context, name string) (*pb.RoleAddResponse, error) {
	return c.conn.RoleAdd(ctx, &pb.RoleAddRequest{Name: name})
}

func (c *AuthClient) RoleDelete(ctx context.Context, name string) (*pb.RoleDeleteResponse, error) {
	return c.conn.RoleDelete(ctx, &pb.RoleDeleteRequest{Name: name})
}

func (c *AuthClient) RoleGet(ctx context.Context, name string) (*pb.RoleGetResponse, error) {
	return c.conn.RoleGet(ctx, &pb.RoleGetRequest{Name: name})
}

func (c *AuthClient) RoleList(ctx context.Context) (*pb.RoleListResponse, error) {
	return c.conn.RoleList(ctx, &pb.RoleListRequest{})
}

func (c *AuthClient) RoleGrantPermission(ctx context.Context, role string, perm *pb.Permission) (*pb.RoleGrantPermissionResponse, error) {
	return c.conn.RoleGrantPermission(ctx, &pb.RoleGrantPermissionRequest{Role: role, Permission: perm})
}

func (c *AuthClient) RoleRevokePermission(ctx context.Context, role string, perm *pb.Permission) (*pb.RoleRevokePermissionResponse, error) {
	return c.conn.RoleRevokePermission(ctx, &pb.RoleRevokePermissionRequest{Role: role, Permission: perm})
}

func (c *AuthClient) Authenticate(ctx context.Context, name string, password []byte) (*pb.AuthenticateResponse, error) {
	return c.conn.Authenticate(ctx, &pb.AuthenticateRequest{Name: name, Password: password})
}

func (c *AuthClient) Enable(ctx context.Context, rootPassword []byte) (*pb.AuthEnableResponse, error) {
	return c.conn.AuthEnable(ctx, &pb.AuthEnableRequest{RootPassword: rootPassword})
}

func (c *AuthClient) Disable(ctx context.Context) (*pb.AuthDisableResponse, error) {
	return c.conn.AuthDisable(ctx, &pb.AuthDisableRequest{})
}

func (c *AuthClient) Status(ctx context.Context) (*pb.AuthStatusResponse, error) {
	return c.conn.AuthStatus(ctx, &pb.AuthStatusRequest{})
}
