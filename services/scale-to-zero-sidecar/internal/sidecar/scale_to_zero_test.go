package sidecar

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"syscall"
	"testing"
	"time"

	"github.com/jackc/pgerrcode"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/require"
	cnpgv1 "github.com/xataio/xata-cnpg/api/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"

	"xata/services/branch-operator/api/v1alpha1"
	"xata/services/scale-to-zero-sidecar/internal/postgres"
)

func TestScaleToZero_Start(t *testing.T) {
	t.Parallel()

	errTest := errors.New("oh noes")

	tests := []struct {
		name       string
		client     func(chan struct{}) *mockClusterClient
		querier    func(chan struct{}) *mockQuerier
		lastActive time.Time

		wantErr error
	}{
		{
			name: "cluster with scale to zero disabled, no hibernation triggered",
			client: func(done chan struct{}) *mockClusterClient {
				return &mockClusterClient{
					getClusterFunc: func(ctx context.Context, forceUpdate bool) (*cnpgv1.Cluster, error) {
						defer func() { done <- struct{}{} }()
						return &cnpgv1.Cluster{
							Status: cnpgv1.ClusterStatus{
								CurrentPrimary: "test-pod-1",
							},
						}, nil
					},
				}
			},
			querier: func(done chan struct{}) *mockQuerier {
				return &mockQuerier{}
			},
			wantErr: nil,
		},
		{
			name: "error getting cluster scale to zero config is ignored",
			client: func(done chan struct{}) *mockClusterClient {
				return &mockClusterClient{
					getClusterFunc: func(ctx context.Context, forceUpdate bool) (*cnpgv1.Cluster, error) {
						defer func() { done <- struct{}{} }()
						return nil, errTest
					},
				}
			},
			querier: func(_ chan struct{}) *mockQuerier {
				return &mockQuerier{}
			},
			wantErr: nil,
		},
		{
			name: "cluster with scale to zero enabled and active cluster, no hibernation triggered",
			client: func(_ chan struct{}) *mockClusterClient {
				return &mockClusterClient{
					getClusterFunc: func(ctx context.Context, forceUpdate bool) (*cnpgv1.Cluster, error) {
						return &cnpgv1.Cluster{
							Status: cnpgv1.ClusterStatus{
								Phase:          healthyClusterStatus,
								CurrentPrimary: "test-pod-1",
							},
							Annotations: map[string]string{
								scaleToZeroEnabledAnnotation: "true",
							},
						}, nil
					},
				}
			},
			querier: func(done chan struct{}) *mockQuerier {
				return &mockQuerier{
					queryFunc: func(ctx context.Context, query string, args ...any) (postgres.Row, error) {
						defer func() { done <- struct{}{} }()
						return &mockRow{
							scanFn: func(dest ...any) error {
								require.Len(t, dest, 1)
								count, ok := dest[0].(*int)
								require.True(t, ok)
								*count = 1 // Simulate an active cluster
								return nil
							},
						}, nil
					},
				}
			},
			wantErr: nil,
		},
		{
			name: "cluster with scale to zero enabled and inactive cluster, hibernation triggered",
			client: func(done chan struct{}) *mockClusterClient {
				return &mockClusterClient{
					getClusterFunc: func(ctx context.Context, forceUpdate bool) (*cnpgv1.Cluster, error) {
						return &cnpgv1.Cluster{
							Status: cnpgv1.ClusterStatus{
								Phase:          healthyClusterStatus,
								CurrentPrimary: "test-pod-1",
							},
							Annotations: map[string]string{
								scaleToZeroEnabledAnnotation: "true",
								inactivityMinutesAnnotation:  "5",
							},
						}, nil
					},
					updateClusterFunc: func(ctx context.Context, cluster *cnpgv1.Cluster) error {
						defer func() { done <- struct{}{} }()
						require.NotNil(t, cluster)
						require.Equal(t, "on", cluster.Annotations[hibernationAnnotation])
						return nil
					},
					getClusterScheduledBackupFunc: func(ctx context.Context) (*cnpgv1.ScheduledBackup, error) {
						return nil, fmt.Errorf("scheduledbackups.postgresql.cnpg.io \"test-cluster\" not found")
					},
				}
			},
			querier: func(_ chan struct{}) *mockQuerier {
				return &mockQuerier{
					queryFunc: func(ctx context.Context, query string, args ...any) (postgres.Row, error) {
						return &mockRow{
							scanFn: func(dest ...any) error {
								require.Len(t, dest, 1)
								count, ok := dest[0].(*int)
								require.True(t, ok)
								*count = 0 // Simulate an inactive cluster
								return nil
							},
						}, nil
					},
				}
			},
			lastActive: time.Now().Add(-time.Minute * 10), // Simulate inactivity

			wantErr: nil,
		},
		{
			name: "cluster with scale to zero enabled and inactive cluster, current primary unknown, hibernation triggered",
			client: func(done chan struct{}) *mockClusterClient {
				return &mockClusterClient{
					getClusterFunc: func(ctx context.Context, forceUpdate bool) (*cnpgv1.Cluster, error) {
						return &cnpgv1.Cluster{
							Status: cnpgv1.ClusterStatus{
								Phase:          healthyClusterStatus,
								CurrentPrimary: "",
							},
							Annotations: map[string]string{
								scaleToZeroEnabledAnnotation: "true",
								inactivityMinutesAnnotation:  "5",
							},
						}, nil
					},
					updateClusterFunc: func(ctx context.Context, cluster *cnpgv1.Cluster) error {
						defer func() { done <- struct{}{} }()
						require.NotNil(t, cluster)
						require.Equal(t, "on", cluster.Annotations[hibernationAnnotation])
						return nil
					},
					getClusterScheduledBackupFunc: func(ctx context.Context) (*cnpgv1.ScheduledBackup, error) {
						return nil, fmt.Errorf("scheduledbackups.postgresql.cnpg.io \"test-cluster\" not found")
					},
				}
			},
			querier: func(_ chan struct{}) *mockQuerier {
				return &mockQuerier{
					queryFunc: func(ctx context.Context, query string, args ...any) (postgres.Row, error) {
						return &mockRow{
							scanFn: func(dest ...any) error {
								require.Len(t, dest, 1)
								count, ok := dest[0].(*int)
								require.True(t, ok)
								*count = 0 // Simulate an inactive cluster
								return nil
							},
						}, nil
					},
				}
			},
			lastActive: time.Now().Add(-time.Minute * 10), // Simulate inactivity

			wantErr: nil,
		},
		{
			name: "cluster with scale to zero enabled and inactive cluster, non primary pod, no checks or hibernation triggered",
			client: func(done chan struct{}) *mockClusterClient {
				return &mockClusterClient{
					getClusterFunc: func(ctx context.Context, forceUpdate bool) (*cnpgv1.Cluster, error) {
						defer func() { done <- struct{}{} }()
						return &cnpgv1.Cluster{
							Status: cnpgv1.ClusterStatus{
								Phase:          healthyClusterStatus,
								CurrentPrimary: "test-pod-2",
							},
							Annotations: map[string]string{
								scaleToZeroEnabledAnnotation: "true",
								inactivityMinutesAnnotation:  "5",
							},
						}, nil
					},
				}
			},
			querier: func(done chan struct{}) *mockQuerier {
				return &mockQuerier{}
			},

			wantErr: nil,
		},
		{
			name: "cluster with scale to zero enabled and inactive cluster, hibernation triggered and scheduled backup paused",
			client: func(done chan struct{}) *mockClusterClient {
				return &mockClusterClient{
					getClusterFunc: func(ctx context.Context, forceUpdate bool) (*cnpgv1.Cluster, error) {
						return &cnpgv1.Cluster{
							Status: cnpgv1.ClusterStatus{
								Phase:          healthyClusterStatus,
								CurrentPrimary: "test-pod-1",
							},
							Annotations: map[string]string{
								scaleToZeroEnabledAnnotation: "true",
								inactivityMinutesAnnotation:  "5",
							},
						}, nil
					},
					updateClusterFunc: func(ctx context.Context, cluster *cnpgv1.Cluster) error {
						defer func() { done <- struct{}{} }()
						require.NotNil(t, cluster)
						require.Equal(t, "on", cluster.Annotations[hibernationAnnotation])
						return nil
					},
					getClusterScheduledBackupFunc: func(ctx context.Context) (*cnpgv1.ScheduledBackup, error) {
						return &cnpgv1.ScheduledBackup{
							Spec: cnpgv1.ScheduledBackupSpec{
								Cluster: cnpgv1.LocalObjectReference{
									Name: "test-cluster",
								},
								Suspend: new(false),
							},
						}, nil
					},
					updateClusterScheduledBackupFunc: func(ctx context.Context, scheduledBackup *cnpgv1.ScheduledBackup) error {
						require.NotNil(t, scheduledBackup)
						require.Equal(t, "test-cluster", scheduledBackup.Spec.Cluster.Name)
						require.NotNil(t, scheduledBackup.Spec.Suspend)
						require.True(t, *scheduledBackup.Spec.Suspend)
						return nil
					},
				}
			},
			querier: func(_ chan struct{}) *mockQuerier {
				return &mockQuerier{
					queryFunc: func(ctx context.Context, query string, args ...any) (postgres.Row, error) {
						return &mockRow{
							scanFn: func(dest ...any) error {
								require.Len(t, dest, 1)
								count, ok := dest[0].(*int)
								require.True(t, ok)
								*count = 0 // Simulate an inactive cluster
								return nil
							},
						}, nil
					},
				}
			},
			lastActive: time.Now().Add(-time.Minute * 10), // Simulate inactivity

			wantErr: nil,
		},
		{
			name: "cluster with scale to zero enabled and inactive cluster, hibernation triggered, scheduled backup get error ignored",
			client: func(done chan struct{}) *mockClusterClient {
				return &mockClusterClient{
					getClusterFunc: func(ctx context.Context, forceUpdate bool) (*cnpgv1.Cluster, error) {
						return &cnpgv1.Cluster{
							Status: cnpgv1.ClusterStatus{
								Phase:          healthyClusterStatus,
								CurrentPrimary: "test-pod-1",
							},
							Annotations: map[string]string{
								scaleToZeroEnabledAnnotation: "true",
								inactivityMinutesAnnotation:  "5",
							},
						}, nil
					},
					updateClusterFunc: func(ctx context.Context, cluster *cnpgv1.Cluster) error {
						defer func() { done <- struct{}{} }()
						require.NotNil(t, cluster)
						require.Equal(t, "on", cluster.Annotations[hibernationAnnotation])
						return nil
					},
					getClusterScheduledBackupFunc: func(ctx context.Context) (*cnpgv1.ScheduledBackup, error) {
						return nil, errTest
					},
				}
			},
			querier: func(_ chan struct{}) *mockQuerier {
				return &mockQuerier{
					queryFunc: func(ctx context.Context, query string, args ...any) (postgres.Row, error) {
						return &mockRow{
							scanFn: func(dest ...any) error {
								require.Len(t, dest, 1)
								count, ok := dest[0].(*int)
								require.True(t, ok)
								*count = 0 // Simulate an inactive cluster
								return nil
							},
						}, nil
					},
				}
			},
			lastActive: time.Now().Add(-time.Minute * 10), // Simulate inactivity

			wantErr: nil,
		},
		{
			name: "cluster with scale to zero enabled and inactive cluster, hibernation triggered, scheduled backup update error ignored",
			client: func(done chan struct{}) *mockClusterClient {
				return &mockClusterClient{
					getClusterFunc: func(ctx context.Context, forceUpdate bool) (*cnpgv1.Cluster, error) {
						return &cnpgv1.Cluster{
							Status: cnpgv1.ClusterStatus{
								Phase:          healthyClusterStatus,
								CurrentPrimary: "test-pod-1",
							},
							Annotations: map[string]string{
								scaleToZeroEnabledAnnotation: "true",
								inactivityMinutesAnnotation:  "5",
							},
						}, nil
					},
					updateClusterFunc: func(ctx context.Context, cluster *cnpgv1.Cluster) error {
						defer func() { done <- struct{}{} }()
						require.NotNil(t, cluster)
						require.Equal(t, "on", cluster.Annotations[hibernationAnnotation])
						return nil
					},
					getClusterScheduledBackupFunc: func(ctx context.Context) (*cnpgv1.ScheduledBackup, error) {
						return &cnpgv1.ScheduledBackup{
							Spec: cnpgv1.ScheduledBackupSpec{
								Cluster: cnpgv1.LocalObjectReference{
									Name: "test-cluster",
								},
								Suspend: new(false),
							},
						}, nil
					},
					updateClusterScheduledBackupFunc: func(ctx context.Context, scheduledBackup *cnpgv1.ScheduledBackup) error {
						return errTest
					},
				}
			},
			querier: func(_ chan struct{}) *mockQuerier {
				return &mockQuerier{
					queryFunc: func(ctx context.Context, query string, args ...any) (postgres.Row, error) {
						return &mockRow{
							scanFn: func(dest ...any) error {
								require.Len(t, dest, 1)
								count, ok := dest[0].(*int)
								require.True(t, ok)
								*count = 0 // Simulate an inactive cluster
								return nil
							},
						}, nil
					},
				}
			},
			lastActive: time.Now().Add(-time.Minute * 10), // Simulate inactivity

			wantErr: nil,
		},
		{
			name: "cluster with scale to zero enabled and inactive cluster, hibernation error ignored",
			client: func(done chan struct{}) *mockClusterClient {
				return &mockClusterClient{
					getClusterFunc: func(ctx context.Context, forceUpdate bool) (*cnpgv1.Cluster, error) {
						return &cnpgv1.Cluster{
							Status: cnpgv1.ClusterStatus{
								Phase:          healthyClusterStatus,
								CurrentPrimary: "test-pod-1",
							},
							Annotations: map[string]string{
								scaleToZeroEnabledAnnotation: "true",
								inactivityMinutesAnnotation:  "5",
							},
						}, nil
					},
					updateClusterFunc: func(ctx context.Context, cluster *cnpgv1.Cluster) error {
						defer func() { done <- struct{}{} }()
						require.NotNil(t, cluster)
						require.Equal(t, "on", cluster.Annotations[hibernationAnnotation])
						return errTest
					},
					getClusterScheduledBackupFunc: func(ctx context.Context) (*cnpgv1.ScheduledBackup, error) {
						return nil, apierrors.NewNotFound(schema.GroupResource{Group: "postgresql.cnpg.io", Resource: "scheduledbackups"}, "test-cluster")
					},
				}
			},
			querier: func(_ chan struct{}) *mockQuerier {
				return &mockQuerier{
					queryFunc: func(ctx context.Context, query string, args ...any) (postgres.Row, error) {
						return &mockRow{
							scanFn: func(dest ...any) error {
								require.Len(t, dest, 1)
								count, ok := dest[0].(*int)
								require.True(t, ok)
								*count = 0 // Simulate an inactive cluster
								return nil
							},
						}, nil
					},
				}
			},
			lastActive: time.Now().Add(-time.Minute * 10), // Simulate inactivity

			wantErr: nil,
		},
		{
			name: "cluster with scale to zero enabled, unable to check activity, error ignored",
			client: func(done chan struct{}) *mockClusterClient {
				return &mockClusterClient{
					getClusterFunc: func(ctx context.Context, forceUpdate bool) (*cnpgv1.Cluster, error) {
						return &cnpgv1.Cluster{
							Status: cnpgv1.ClusterStatus{
								Phase:          healthyClusterStatus,
								CurrentPrimary: "test-pod-1",
							},
							Annotations: map[string]string{
								scaleToZeroEnabledAnnotation: "true",
								inactivityMinutesAnnotation:  "5",
							},
						}, nil
					},
				}
			},
			querier: func(done chan struct{}) *mockQuerier {
				return &mockQuerier{
					queryFunc: func(ctx context.Context, query string, args ...any) (postgres.Row, error) {
						defer func() { done <- struct{}{} }()
						return &mockRow{
							scanFn: func(dest ...any) error {
								return errTest
							},
						}, nil
					},
				}
			},
			lastActive: time.Now().Add(-time.Minute * 10), // Simulate inactivity

			wantErr: nil,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			doneChan := make(chan struct{})
			defer close(doneChan)
			ctx, cancel := context.WithTimeout(context.Background(), time.Second*5)
			defer cancel()

			stz := &scaleToZero{
				client:         tc.client(doneChan),
				currentPodName: "test-pod-1",
				clusterName:    "test-cluster",
				lastActive:     time.Now(),
				checkInterval:  time.Millisecond * 100,
				pgQuerier:      tc.querier(doneChan),
			}

			if !tc.lastActive.IsZero() {
				stz.lastActive = tc.lastActive
			}

			go func() {
				defer stz.Stop(ctx)
				err := stz.Start(ctx)
				require.ErrorIs(t, err, tc.wantErr)
			}()

			select {
			case <-doneChan:
				return
			case <-ctx.Done():
				require.Fail(t, "timeout waiting for test to complete")
			}
		})
	}
}

func TestScaleToZero_isClusterActive(t *testing.T) {
	t.Parallel()
	errTest := errors.New("oh noes")

	inactivityMinutes := 5
	now := time.Now()
	twoMinutesBeforeNow := now.Add(-2 * time.Minute)
	tenMinutesBeforeNow := now.Add(-10 * time.Minute)

	tests := []struct {
		name           string
		client         *mockClusterClient
		querier        *mockQuerier
		querierFactory func(ctx context.Context, url string) (postgres.Querier, error)
		lastActive     time.Time

		wantLastActive time.Time
		wantActive     bool
		wantErr        error
	}{
		{
			name:   "last active is zero, cluster is not active",
			client: &mockClusterClient{},
			querier: &mockQuerier{
				queryFunc: func(ctx context.Context, query string, args ...any) (postgres.Row, error) {
					return &mockRow{
						scanFn: func(dest ...any) error {
							count, ok := dest[0].(*int)
							require.True(t, ok)
							*count = 0
							return nil
						},
					}, nil
				},
			},
			lastActive: time.Time{},

			wantLastActive: now,
			wantActive:     true,
			wantErr:        nil,
		},
		{
			name:   "last active is zero, cluster is active",
			client: &mockClusterClient{},
			querier: &mockQuerier{
				queryFunc: func(ctx context.Context, query string, args ...any) (postgres.Row, error) {
					return &mockRow{
						scanFn: func(dest ...any) error {
							count, ok := dest[0].(*int)
							require.True(t, ok)
							*count = 2
							return nil
						},
					}, nil
				},
			},
			lastActive: time.Time{},

			wantLastActive: now,
			wantActive:     true,
			wantErr:        nil,
		},
		{
			name:   "openConnections returns error",
			client: &mockClusterClient{},
			querier: &mockQuerier{
				queryFunc: func(ctx context.Context, query string, args ...any) (postgres.Row, error) {
					return &mockRow{
						scanFn: func(dest ...any) error {
							return errTest
						},
					}, nil
				},
			},
			lastActive: twoMinutesBeforeNow,

			wantLastActive: twoMinutesBeforeNow,
			wantActive:     false,
			wantErr:        errTest,
		},
		{
			name:   "openConnections returns > 0, cluster is active",
			client: &mockClusterClient{},
			querier: &mockQuerier{
				queryFunc: func(ctx context.Context, query string, args ...any) (postgres.Row, error) {
					return &mockRow{
						scanFn: func(dest ...any) error {
							count, ok := dest[0].(*int)
							require.True(t, ok)
							*count = 3
							return nil
						},
					}, nil
				},
			},
			lastActive: tenMinutesBeforeNow,

			wantLastActive: now,
			wantActive:     true,
			wantErr:        nil,
		},
		{
			name:   "openConnections returns 0, lastActive within inactivity window, cluster is active",
			client: &mockClusterClient{},
			querier: &mockQuerier{
				queryFunc: func(ctx context.Context, query string, args ...any) (postgres.Row, error) {
					return &mockRow{
						scanFn: func(dest ...any) error {
							count, ok := dest[0].(*int)
							require.True(t, ok)
							*count = 0
							return nil
						},
					}, nil
				},
			},
			lastActive: twoMinutesBeforeNow,

			wantLastActive: twoMinutesBeforeNow,
			wantActive:     true,
			wantErr:        nil,
		},
		{
			name:   "openConnections returns 0, lastActive outside inactivity window, cluster is inactive",
			client: &mockClusterClient{},
			querier: &mockQuerier{
				queryFunc: func(ctx context.Context, query string, args ...any) (postgres.Row, error) {
					return &mockRow{
						scanFn: func(dest ...any) error {
							count, ok := dest[0].(*int)
							require.True(t, ok)
							*count = 0
							return nil
						},
					}, nil
				},
			},
			lastActive: tenMinutesBeforeNow,

			wantLastActive: tenMinutesBeforeNow,
			wantActive:     false,
			wantErr:        nil,
		},
		{
			name: "openConnections returns ECONNREFUSED, reinit succeeds, cluster active",
			client: &mockClusterClient{
				getClusterCredentialsFunc: func(ctx context.Context) (*postgreSQLCredentials, error) {
					return &postgreSQLCredentials{}, nil
				},
			},
			querier: &mockQuerier{
				queryFunc: func(ctx context.Context, query string, args ...any) (postgres.Row, error) {
					return &mockRow{
						scanFn: func(dest ...any) error {
							return syscall.ECONNREFUSED
						},
					}, nil
				},
			},
			querierFactory: func(ctx context.Context, url string) (postgres.Querier, error) {
				return &mockQuerier{
					queryFunc: func(ctx context.Context, query string, args ...any) (postgres.Row, error) {
						return &mockRow{
							scanFn: func(dest ...any) error {
								count, ok := dest[0].(*int)
								require.True(t, ok)
								*count = 2
								return nil
							},
						}, nil
					},
				}, nil
			},
			lastActive: tenMinutesBeforeNow,

			wantLastActive: now,
			wantActive:     true,
			wantErr:        nil,
		},
		{
			name: "openConnections returns ECONNREFUSED, reinit fails",
			client: &mockClusterClient{
				getClusterCredentialsFunc: func(ctx context.Context) (*postgreSQLCredentials, error) {
					return nil, errTest
				},
			},
			querier: &mockQuerier{
				queryFunc: func(ctx context.Context, query string, args ...any) (postgres.Row, error) {
					return &mockRow{
						scanFn: func(dest ...any) error {
							return syscall.ECONNREFUSED
						},
					}, nil
				},
			},
			querierFactory: func(ctx context.Context, url string) (postgres.Querier, error) {
				return nil, errTest
			},
			lastActive: tenMinutesBeforeNow,

			wantLastActive: tenMinutesBeforeNow,
			wantActive:     false,
			wantErr:        errTest,
		},
		{
			name: "openConnections returns ECONNREFUSED, reinit ok, but query after reinit fails",
			client: &mockClusterClient{
				getClusterCredentialsFunc: func(ctx context.Context) (*postgreSQLCredentials, error) {
					return &postgreSQLCredentials{}, nil
				},
			},
			querier: &mockQuerier{
				queryFunc: func(ctx context.Context, query string, args ...any) (postgres.Row, error) {
					return &mockRow{
						scanFn: func(dest ...any) error {
							return syscall.ECONNREFUSED
						},
					}, nil
				},
			},
			querierFactory: func(ctx context.Context, url string) (postgres.Querier, error) {
				return &mockQuerier{
					queryFunc: func(ctx context.Context, query string, args ...any) (postgres.Row, error) {
						return &mockRow{
							scanFn: func(dest ...any) error {
								return errTest
							},
						}, nil
					},
				}, nil
			},
			lastActive: tenMinutesBeforeNow,

			wantLastActive: tenMinutesBeforeNow,
			wantActive:     false,
			wantErr:        errTest,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			stz := &scaleToZero{
				client:           tc.client,
				pgQuerier:        tc.querier,
				pgQuerierFactory: tc.querierFactory,
				currentPodName:   "test-pod",
				clusterName:      "test-cluster",
				lastActive:       tc.lastActive,
			}

			isActive, err := stz.isClusterActive(context.Background(), inactivityMinutes)
			require.Equal(t, tc.wantActive, isActive)
			require.WithinDuration(t, tc.wantLastActive, stz.lastActive, 5*time.Second)
			require.ErrorIs(t, err, tc.wantErr)
		})
	}
}

func Test_hibernate(t *testing.T) {
	t.Parallel()

	errTest := errors.New("oh noes")

	tests := []struct {
		name   string
		client *mockClusterClient

		wantErr error
	}{
		{
			name: "cluster is not healthy, should skip hibernation",
			client: &mockClusterClient{
				getClusterFunc: func(ctx context.Context, forceUpdate bool) (*cnpgv1.Cluster, error) {
					return &cnpgv1.Cluster{
						Status: cnpgv1.ClusterStatus{
							Phase: "NotHealthy",
						},
						Annotations: map[string]string{},
					}, nil
				},
				updateClusterFunc: func(ctx context.Context, cluster *cnpgv1.Cluster) error {
					return errors.New("updateClusterFn should not be called")
				},
				patchBranchHibernationFunc: func(ctx context.Context, branch *v1alpha1.Branch) error {
					return errors.New("patchBranchHibernationFunc should not be called")
				},
			},
			wantErr: nil,
		},
		{
			name: "no branch, cluster is healthy, nil annotations, should hibernate and suspend scheduled backup",
			client: &mockClusterClient{
				getClusterFunc: func(ctx context.Context, forceUpdate bool) (*cnpgv1.Cluster, error) {
					return &cnpgv1.Cluster{
						Status: cnpgv1.ClusterStatus{
							Phase: healthyClusterStatus,
						},
						ObjectMeta: metav1.ObjectMeta{},
					}, nil
				},
				getClusterScheduledBackupFunc: func(ctx context.Context) (*cnpgv1.ScheduledBackup, error) {
					return &cnpgv1.ScheduledBackup{
						Spec: cnpgv1.ScheduledBackupSpec{
							Cluster: cnpgv1.LocalObjectReference{
								Name: "test-cluster",
							},
						},
					}, nil
				},
				updateClusterFunc: func(ctx context.Context, cluster *cnpgv1.Cluster) error {
					require.Equal(t, "on", cluster.Annotations[hibernationAnnotation])
					return nil
				},
				updateClusterScheduledBackupFunc: func(ctx context.Context, scheduledBackup *cnpgv1.ScheduledBackup) error {
					require.NotNil(t, scheduledBackup)
					require.NotNil(t, scheduledBackup.Spec.Suspend)
					require.True(t, *scheduledBackup.Spec.Suspend)
					return nil
				},
			},
			wantErr: nil,
		},
		{
			name: "no branch, cluster is healthy, annotation succeeds",
			client: &mockClusterClient{
				getClusterFunc: func(ctx context.Context, forceUpdate bool) (*cnpgv1.Cluster, error) {
					return &cnpgv1.Cluster{
						Status: cnpgv1.ClusterStatus{
							Phase: healthyClusterStatus,
						},
						Annotations: map[string]string{},
					}, nil
				},
				getClusterScheduledBackupFunc: func(ctx context.Context) (*cnpgv1.ScheduledBackup, error) {
					return &cnpgv1.ScheduledBackup{
						Spec: cnpgv1.ScheduledBackupSpec{
							Cluster: cnpgv1.LocalObjectReference{
								Name: "test-cluster",
							},
						},
					}, nil
				},
				updateClusterFunc: func(ctx context.Context, cluster *cnpgv1.Cluster) error {
					require.Equal(t, "on", cluster.Annotations[hibernationAnnotation])
					return nil
				},
			},
			wantErr: nil,
		},
		{
			name: "no branch, cluster is healthy, updateCluster returns error",
			client: &mockClusterClient{
				getClusterFunc: func(ctx context.Context, forceUpdate bool) (*cnpgv1.Cluster, error) {
					return &cnpgv1.Cluster{
						Status: cnpgv1.ClusterStatus{
							Phase: healthyClusterStatus,
						},
						Annotations: map[string]string{},
					}, nil
				},
				updateClusterFunc: func(ctx context.Context, cluster *cnpgv1.Cluster) error {
					return errTest
				},
			},
			wantErr: errTest,
		},
		{
			name: "no branch, cluster is healthy, getClusterScheduledBackup returns not found error - no error returned",
			client: &mockClusterClient{
				getClusterFunc: func(ctx context.Context, forceUpdate bool) (*cnpgv1.Cluster, error) {
					return &cnpgv1.Cluster{
						Status: cnpgv1.ClusterStatus{
							Phase: healthyClusterStatus,
						},
						Annotations: map[string]string{},
					}, nil
				},
				getClusterScheduledBackupFunc: func(ctx context.Context) (*cnpgv1.ScheduledBackup, error) {
					return nil, apierrors.NewNotFound(
						schema.GroupResource{
							Group:    "postgresql.cnpg.io",
							Resource: "scheduledbackups",
						}, "test-cluster")
				},
			},
			wantErr: nil,
		},
		{
			name: "no branch, cluster is healthy, getClusterScheduledBackup returns error - error is returned",
			client: &mockClusterClient{
				getClusterFunc: func(ctx context.Context, forceUpdate bool) (*cnpgv1.Cluster, error) {
					return &cnpgv1.Cluster{
						Status: cnpgv1.ClusterStatus{
							Phase: healthyClusterStatus,
						},
						Annotations: map[string]string{},
					}, nil
				},
				getClusterScheduledBackupFunc: func(ctx context.Context) (*cnpgv1.ScheduledBackup, error) {
					return nil, errTest
				},
			},
			wantErr: errTest,
		},
		{
			name: "branch exists, cluster is healthy - branch should be hibnernated",
			client: &mockClusterClient{
				getClusterFunc: func(ctx context.Context, forceUpdate bool) (*cnpgv1.Cluster, error) {
					return &cnpgv1.Cluster{
						Status: cnpgv1.ClusterStatus{
							Phase: healthyClusterStatus,
						},
						Annotations: map[string]string{},
					}, nil
				},
				getBranchFunc: func(ctx context.Context) (*v1alpha1.Branch, error) {
					return &v1alpha1.Branch{}, nil
				},
				patchBranchHibernationFunc: func(ctx context.Context, branch *v1alpha1.Branch) error {
					require.NotNil(t, branch)
					return nil
				},
			},
			wantErr: nil,
		},
		{
			name: "branch exists with wakeup-pool annotation, cluster is healthy - cluster name should be removed",
			client: &mockClusterClient{
				getClusterFunc: func(ctx context.Context, forceUpdate bool) (*cnpgv1.Cluster, error) {
					return &cnpgv1.Cluster{
						Status: cnpgv1.ClusterStatus{
							Phase: healthyClusterStatus,
						},
						Annotations: map[string]string{},
					}, nil
				},
				getBranchFunc: func(ctx context.Context) (*v1alpha1.Branch, error) {
					return &v1alpha1.Branch{
						Annotations: map[string]string{
							v1alpha1.WakeupPoolAnnotation: "some-pool",
						},
					}, nil
				},
				patchBranchHibernationFunc: func(ctx context.Context, branch *v1alpha1.Branch) error {
					require.Fail(t, "patchBranchHibernation should not be called for pool hibernation")
					return nil
				},
				patchBranchClusterNameFunc: func(ctx context.Context, branch *v1alpha1.Branch) error {
					// return the test error to verify that this function is called
					return errTest
				},
			},
			wantErr: errTest,
		},
		{
			name: "branch exists, cluster is healthy, updateBranch returns error - error is returned",
			client: &mockClusterClient{
				getClusterFunc: func(ctx context.Context, forceUpdate bool) (*cnpgv1.Cluster, error) {
					return &cnpgv1.Cluster{
						Status: cnpgv1.ClusterStatus{
							Phase: healthyClusterStatus,
						},
						Annotations: map[string]string{},
					}, nil
				},
				getBranchFunc: func(ctx context.Context) (*v1alpha1.Branch, error) {
					return &v1alpha1.Branch{}, nil
				},
				patchBranchHibernationFunc: func(ctx context.Context, branch *v1alpha1.Branch) error {
					return errTest
				},
			},
			wantErr: errTest,
		},
		{
			name: "getCluster returns error",
			client: &mockClusterClient{
				getClusterFunc: func(ctx context.Context, forceUpdate bool) (*cnpgv1.Cluster, error) {
					return nil, errTest
				},
			},
			wantErr: errTest,
		},
		{
			name: "getBranch returns error",
			client: &mockClusterClient{
				getClusterFunc: func(ctx context.Context, forceUpdate bool) (*cnpgv1.Cluster, error) {
					return &cnpgv1.Cluster{
						Status: cnpgv1.ClusterStatus{
							Phase: healthyClusterStatus,
						},
					}, nil
				},
				getBranchFunc: func(ctx context.Context) (*v1alpha1.Branch, error) {
					return nil, errTest
				},
			},
			wantErr: errTest,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			stz := &scaleToZero{
				client:         tc.client,
				currentPodName: "test-pod",
			}

			err := stz.hibernate(context.Background())
			require.ErrorIs(t, err, tc.wantErr)
		})
	}
}

func TestScaleToZero_getScaleToZeroConfig(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		cluster *cnpgv1.Cluster

		wantCfg *scaleToZeroConfig
	}{
		{
			name: "scale to zero enabled with valid inactivity minutes",
			cluster: &cnpgv1.Cluster{
				Annotations: map[string]string{
					scaleToZeroEnabledAnnotation: "true",
					inactivityMinutesAnnotation:  "10",
				},
			},
			wantCfg: &scaleToZeroConfig{
				enabled:           true,
				inactivityMinutes: 10,
			},
		},
		{
			name: "scale to zero enabled with invalid inactivity minutes uses default",
			cluster: &cnpgv1.Cluster{
				Annotations: map[string]string{
					scaleToZeroEnabledAnnotation: "true",
					inactivityMinutesAnnotation:  "notanumber",
				},
			},
			wantCfg: &scaleToZeroConfig{
				enabled:           true,
				inactivityMinutes: defaultInactivityMinutes,
			},
		},
		{
			name: "no scale to zero annotations, uses default values",
			cluster: &cnpgv1.Cluster{
				Annotations: map[string]string{},
			},
			wantCfg: &scaleToZeroConfig{
				enabled:           false,
				inactivityMinutes: defaultInactivityMinutes,
			},
		},
		{
			name: "scale to zero enabled, no inactivity annotation, uses default inactivity minutes",
			cluster: &cnpgv1.Cluster{
				Annotations: map[string]string{
					scaleToZeroEnabledAnnotation: "true",
				},
			},
			wantCfg: &scaleToZeroConfig{
				enabled:           true,
				inactivityMinutes: defaultInactivityMinutes,
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			stz := &scaleToZero{}
			cfg := stz.getClusterScaleToZeroConfig(context.Background(), tc.cluster)
			require.Equal(t, tc.wantCfg, cfg)
		})
	}
}

func Test_isPostgresUnavailable(t *testing.T) {
	t.Parallel()

	tests := map[string]struct {
		err  error
		want bool
	}{
		"nil error": {
			err:  nil,
			want: false,
		},
		"connection refused on the socket": {
			err:  fmt.Errorf("query open connections: %w", &net.OpError{Op: "dial", Net: "unix", Err: os.NewSyscallError("connect", syscall.ECONNREFUSED)}),
			want: true,
		},
		"socket file does not exist": {
			err:  fmt.Errorf("query open connections: %w", &net.OpError{Op: "dial", Net: "unix", Err: os.NewSyscallError("connect", syscall.ENOENT)}),
			want: true,
		},
		"database system is starting up": {
			err:  fmt.Errorf("query open connections: %w", &pgconn.PgError{Code: pgerrcode.CannotConnectNow}),
			want: true,
		},
		"authentication error": {
			err:  fmt.Errorf("query open connections: %w", &pgconn.PgError{Code: pgerrcode.InvalidPassword}),
			want: false,
		},
		"other error": {
			err:  errors.New("oh noes"),
			want: false,
		},
	}

	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			got := isPostgresUnavailable(tc.err)
			require.Equal(t, tc.want, got)
		})
	}
}
