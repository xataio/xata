package cnpg

import (
	"context"

	"k8s.io/apimachinery/pkg/types"

	v1 "k8s.io/api/core/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

//go:generate go run github.com/vektra/mockery/v2 --with-expecter --name Connector

// Connector is an interface for interacting with the cnpg operator
type Connector interface {
	GetClusterCredentials(ctx context.Context, id, namespace, username string) (*Credentials, error)
}

type Credentials struct {
	SecretVersion string
	Username      string
	Password      string
}

type DefaultConnector struct {
	KubernetesClient client.Client
}

func (c *DefaultConnector) GetClusterCredentials(ctx context.Context, id, namespace, username string) (*Credentials, error) {
	// Read the secret with Kubernetes client
	var secret v1.Secret
	err := c.KubernetesClient.Get(ctx, types.NamespacedName{
		Namespace: namespace,
		Name:      id + "-" + username,
	}, &secret)
	if err != nil {
		return nil, err
	}

	return &Credentials{
		SecretVersion: secret.ResourceVersion,
		Username:      string(secret.Data[v1.BasicAuthUsernameKey]),
		Password:      string(secret.Data[v1.BasicAuthPasswordKey]),
	}, nil
}
